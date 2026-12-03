////////////////////////////////////////////////////////////////////////////
//
// Copyright (c) 2024-2026 60East Technologies Inc., All Rights Reserved.
//
// This computer software is owned by 60East Technologies Inc. and is
// protected by U.S. copyright laws and other laws and by international
// treaties.  This computer software is furnished by 60East Technologies
// Inc. pursuant to a written license agreement and may be used, copied,
// transmitted, and stored only in accordance with the terms of such
// license agreement and with the inclusion of the above copyright notice.
// This computer software or any other copies thereof may not be provided
// or otherwise made available to any other person.
//
// U.S. Government Restricted Rights.  This computer software: (a) was
// developed at private expense and is in all respects the proprietary
// information of 60East Technologies Inc.; (b) was not developed with
// government funds; (c) is a trade secret of 60East Technologies Inc.
// for all purposes of the Freedom of Information Act; and (d) is a
// commercial item and thus, pursuant to Section 12.212 of the Federal
// Acquisition Regulations (FAR) and DFAR Supplement Section 227.7202,
// Government's use, duplication or disclosure of the computer software
// is subject to the restrictions set forth by 60East Technologies Inc..
//
////////////////////////////////////////////////////////////////////////////

package com.crankuptheamps.flink;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import com.crankuptheamps.client.BookmarkStore;
import com.crankuptheamps.client.Command;
import com.crankuptheamps.client.CommandId;
import com.crankuptheamps.client.ConnectionStateListener;
import com.crankuptheamps.client.HAClient;
import com.crankuptheamps.client.JSONMessage;
import com.crankuptheamps.client.MemoryBookmarkStore;
import com.crankuptheamps.client.Message;
import com.crankuptheamps.client.MessageHandler;
import com.crankuptheamps.client.exception.AMPSException;
import com.crankuptheamps.flink.source.reader.AMPSSourceReader;
import com.crankuptheamps.flink.source.reader.deserializer.AMPSDataOnlyDeserializationSchemaWrapper;
import com.crankuptheamps.flink.source.split.AMPSSplit;
import com.crankuptheamps.flink.testutils.AMPSReaderOutput;
import com.crankuptheamps.flink.testutils.AMPSSourceReaderContext;
import com.crankuptheamps.flink.testutils.TestConstants;
import com.crankuptheamps.flink.util.AMPSQueueSemantics;
import com.crankuptheamps.flink.util.function.BookmarkStoreFunction;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

@Timeout(value = TestConstants.LONG_TIMEOUT, unit = TimeUnit.SECONDS)
public class AMPSSourceReaderLifecycleTest {

    @Test
    public void testReplacementPreservesResourcesAndPendingCheckpoints() throws Exception {
        replacementPreservesResources(false);
    }

    @Test
    public void testReplacementPreservesDefaultBookmarkStore() throws Exception {
        replacementPreservesResources(true);
    }

    private void replacementPreservesResources(boolean useDefaultStore) throws Exception {
        FakeClient client = new FakeClient();
        TrackingStore store = new TrackingStore();
        AtomicInteger factories = new AtomicInteger();
        BookmarkStoreFunction factory = useDefaultStore
                ? null
                : name -> { factories.incrementAndGet(); return store; };

        try (AMPSSourceReader<String> reader = reader(client, factory)) {
            reader.addSplits(List.of(new AMPSSplit("topic", "/id=1")));
            assertEquals(0, client.starts);
            reader.start();
            BookmarkStore installedStore = client.getBookmarkStore();
            reader.start();
            await(() -> client.commands.size() == 1);
            AMPSReaderOutput<String> output = new AMPSReaderOutput<>();
            client.send(0, "first", false);
            awaitPoll(reader, output, () -> output.getRecords().size() == 1);
            client.send(0, "", true);
            awaitPoll(reader, output, () -> reader.getNumberOfCurrentlyAssignedSplits() == 0);
            // pollNext shuts down an idle fetcher. Keep its unsubscribe blocked while replacing it.
            awaitPoll(reader, output, () -> client.oldCleanupEntered.getCount() == 0);

            reader.addSplits(List.of(new AMPSSplit("topic", "/id=2")));
            await(() -> client.commands.size() == 2);
            assertNotEquals(client.commands.get(0).getSubId(), client.commands.get(1).getSubId());
            assertSame(installedStore, client.getBookmarkStore());
            assertEquals(1, client.starts);
            assertEquals(1, client.names);
            assertEquals(1, client.listeners);
            assertEquals(useDefaultStore ? 0 : 1, factories.get());
            assertEquals(0, client.closes);
            assertEquals(0, store.closes);

            client.releaseOldCleanup.countDown();
            await(() -> client.unsubscribed.size() == 1);
            assertEquals(new CommandId("command-0"), client.unsubscribed.get(0));
            // A callback delivered to the retired handler must return even with a full old buffer.
            client.send(0, "late", false);
            client.send(0, "late", false);
            client.send(1, "second", false);
            awaitPoll(reader, output, () -> output.getRecords().size() == 2);
            assertEquals(List.of("first", "second"), output.getRecords());
            reader.getRecordEmitter().snapshotPendingMessages(7);
            assertEquals(2, reader.getRecordEmitter().getPendingMessagesByCheckpoint().get(7L).size());
        } finally {
            client.releaseOldCleanup.countDown();
        }

        assertEquals(1, client.closes);
        assertEquals(useDefaultStore ? 0 : 1, store.closes);
        assertEquals(2, client.unsubscribed.size());
    }

    @Test
    public void testDefaultStoreIsInstalledOnceAndCloseIsIdempotent() throws Exception {
        FakeClient client = new FakeClient();
        AMPSSourceReader<String> reader = reader(client, null);

        reader.start();
        BookmarkStore store = client.getBookmarkStore();
        assertInstanceOf(MemoryBookmarkStore.class, store);

        reader.start();
        assertSame(store, client.getBookmarkStore());
        reader.close();
        reader.close();
        assertEquals(1, client.closes);
    }

    @Test
    public void testCloseBeforeStartDoesNotAllocateOrConnect() throws Exception {
        FakeClient client = new FakeClient();
        AtomicInteger factories = new AtomicInteger();
        AMPSSourceReader<String> reader = reader(client, name -> {
            factories.incrementAndGet();
            return new TrackingStore();
        });

        reader.close();
        reader.close();
        assertEquals(0, factories.get());
        assertEquals(0, client.names);
        assertEquals(0, client.starts);
        assertEquals(1, client.closes);
    }

    @Test
    public void testStartupFailureKeepsOriginalExceptionAndCleansResources() throws Exception {
        FakeClient client = new FakeClient();
        client.failStartup = new IllegalStateException("startup");
        client.failClose = true;
        TrackingStore store = new TrackingStore();
        AMPSSourceReader<String> reader = reader(client, name -> store);

        assertSame(client.failStartup, assertThrows(IllegalStateException.class, reader::start));
        assertEquals(1, client.failStartup.getSuppressed().length);
        assertEquals(1, store.closes);
        reader.close();
        assertEquals(1, client.closes);
    }

    @Test
    public void testCleanupContinuesAfterClientFailureAndReturnsName() throws Exception {
        FakeClient client = new FakeClient();
        client.failClose = true;
        TrackingStore store = new TrackingStore();
        store.failClose = true;
        AMPSSourceReader<String> reader = reader(client, name -> store);

        reader.start();
        String name = client.getName();
        IllegalStateException failure = assertThrows(IllegalStateException.class, reader::close);
        assertEquals(1, failure.getSuppressed().length);
        reader.close();
        assertEquals(1, store.closes);

        FakeClient replacement = new FakeClient();
        try (AMPSSourceReader<String> next = reader(replacement, null)) {
            next.start();
            assertEquals(name, replacement.getName());
        }
    }

    private static void await(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) Thread.sleep(5);
        assertTrue(condition.getAsBoolean(), "Timed out waiting for lifecycle transition");
    }

    private static void awaitPoll(AMPSSourceReader<String> reader, AMPSReaderOutput<String> output,
                                  BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            reader.pollNext(output);
            Thread.sleep(5);
        }
        assertTrue(condition.getAsBoolean(), "Timed out waiting for records or fetcher retirement");
    }

    private AMPSSourceReader<String> reader(FakeClient client, BookmarkStoreFunction factory) {
        return new AMPSSourceReader<>(new AMPSSourceReaderContext(),
            new AMPSDataOnlyDeserializationSchemaWrapper<>(TestConstants.getStringSchema()),
            "tcp://unused:9080/amps/json", "topic", "lifecycle", null, null, factory,
            null, "0", AMPSQueueSemantics.NONE, 10, 0, 0, DeliveryGuarantee.AT_LEAST_ONCE,
            "subscribe", null, 1, 10, null, null, 0, client, new Configuration(),
            0, 0, true, 0, 0, false, Collections.emptySet(), null);
    }

    private static class TrackingStore extends MemoryBookmarkStore {
        int closes;
        boolean failClose;

        @Override
        public void close() throws AMPSException {
            closes++;
            if (failClose) throw new IllegalStateException("store cleanup");
            super.close();
        }
    }

    private static class FakeClient extends HAClient {
        int starts, names, closes, listeners;
        boolean failClose;
        RuntimeException failStartup;
        final List<Command> commands = new CopyOnWriteArrayList<>();
        final List<MessageHandler> handlers = new CopyOnWriteArrayList<>();
        final List<CommandId> unsubscribed = new CopyOnWriteArrayList<>();
        final CountDownLatch oldCleanupEntered = new CountDownLatch(1);
        final CountDownLatch releaseOldCleanup = new CountDownLatch(1);

        @Override
        public void setName(String name) {
            names++;
            super.setName(name);
        }

        @Override
        public void connectAndLogon() {
            starts++;
            if (failStartup != null) throw failStartup;
        }

        @Override
        public void addConnectionStateListener(ConnectionStateListener listener) {
            listeners++;
        }

        @Override
        public Message allocateMessage() {
            return new JSONMessage(StandardCharsets.UTF_8.newEncoder(), StandardCharsets.UTF_8.newDecoder());
        }

        @Override
        public CommandId executeAsync(Command command, MessageHandler handler) {
            int index = commands.size();
            handlers.add(handler);
            commands.add(command);
            return new CommandId("command-" + index);
        }

        @Override
        public void unsubscribe() {
            fail("Must only unsubscribe owned command IDs");
        }

        @Override
        public void unsubscribe(CommandId command) {
            if (command.equals(new CommandId("command-0"))) {
                oldCleanupEntered.countDown();
                try {
                    assertTrue(releaseOldCleanup.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
            unsubscribed.add(command);
        }

        @Override
        public void close() {
            closes++;
            if (failClose) throw new IllegalStateException("cleanup");
        }

        void send(int index, String data, boolean completed) {
            Message message = allocateMessage();
            message.setData(data);
            message.setCommand(completed ? Message.Command.Ack : Message.Command.Publish);
            if (completed) message.setAckType(Message.AckType.Completed);
            handlers.get(index).invoke(message);
        }
    }
}
