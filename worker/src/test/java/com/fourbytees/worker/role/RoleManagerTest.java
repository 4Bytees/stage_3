package com.fourbytees.worker.role;

import com.fourbytees.common.coord.memory.InMemoryCoordination;
import com.fourbytees.common.role.Role;
import com.fourbytees.common.spi.KeyValueStore;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

import static org.junit.jupiter.api.Assertions.*;

public class RoleManagerTest {

    static final class FakeRole implements Role {
        private final String name;
        private final AtomicBoolean running = new AtomicBoolean();
        final AtomicInteger starts = new AtomicInteger();
        final AtomicInteger stops = new AtomicInteger();

        FakeRole(String name) { this.name = name; }

        @Override public String name() { return name; }

        @Override public void start() { if (running.compareAndSet(false, true)) starts.incrementAndGet(); }

        @Override public void stop() { if (running.compareAndSet(true, false)) stops.incrementAndGet(); }

        @Override public boolean isRunning() { return running.get(); }
    }

    private final KeyValueStore<String, String> assignments = new InMemoryCoordination().map("role-assignments");
    private final FakeRole crawl = new FakeRole("crawl");
    private final FakeRole index = new FakeRole("index");
    private final FakeRole search = new FakeRole("search");
    private final RoleManager manager = new RoleManager("node-1", assignments);

    {
        manager.register(crawl);
        manager.register(index);
        manager.register(search);
    }

    @Test
    void startsOnlyTheRequestedRoles() {
        Set<String> active = manager.setRoles(Set.of("crawl", "search"));
        assertEquals(Set.of("crawl", "search"), active);
        assertTrue(crawl.isRunning());
        assertFalse(index.isRunning());
        assertTrue(search.isRunning());
        assertEquals("crawl,search", assignments.get("node-1"));
    }

    @Test
    void rolesChangeAtRuntimeWithoutRestart() {
        manager.setRoles(Set.of("search"));
        manager.setRoles(Set.of("crawl", "index", "search"));
        assertEquals(Set.of("crawl", "index", "search"), manager.activeRoles());
        assertEquals(1, search.starts.get(), "search was not restarted");
        manager.setRoles(Set.of("index"));
        assertEquals(Set.of("index"), manager.activeRoles());
        assertEquals(1, crawl.stops.get());
        assertEquals(1, search.stops.get());
        manager.setRoles(Set.of());
        assertTrue(manager.activeRoles().isEmpty());
    }

    @Test
    void unknownRoleIsRejectedAndNothingChanges() {
        manager.setRoles(Set.of("search"));
        assertThrows(IllegalArgumentException.class, () -> manager.setRoles(Set.of("crawl", "bogus")));
        assertEquals(Set.of("search"), manager.activeRoles());
        assertFalse(crawl.isRunning());
    }

    @Test
    void assignmentWrittenByAnotherNodeAppliesHere() {
        manager.watchAssignments();
        manager.setRoles(Set.of("search"));
        assignments.put("node-1", "crawl,index");      // e.g. an operator on node-2 reassigns node-1
        assertEquals(Set.of("crawl", "index"), manager.activeRoles());
        assertFalse(search.isRunning());
    }

    @Test
    void assignmentForAnotherNodeDoesNotTouchLocalRoles() {
        manager.watchAssignments();
        manager.setRoles(Set.of("search"));
        manager.assignTo("node-2", Set.of("crawl"));
        assertEquals("crawl", assignments.get("node-2"));
        assertEquals(Set.of("search"), manager.activeRoles());
    }

    @Test
    void invalidAssignmentFromTheMapIsIgnored() {
        manager.watchAssignments();
        manager.setRoles(Set.of("search"));
        assignments.put("node-1", "nonsense");
        assertEquals(Set.of("search"), manager.activeRoles());
    }

    @Test
    void stopAllStopsEverything() {
        manager.setRoles(Set.of("crawl", "index", "search"));
        manager.stopAll();
        assertTrue(manager.activeRoles().isEmpty());
    }

    @Test
    void parseHandlesWhitespaceCaseAndNull() {
        // Arrange & Act & Assert
        assertEquals(Set.of("crawl", "index"), RoleManager.parse(" Crawl , INDEX ,, "));
        assertEquals(Set.of(), RoleManager.parse(null));
        assertEquals(Set.of(), RoleManager.parse("   "));
    }

    @Test
    void lateAssignmentNotificationAfterStopAllDoesNotResurrectRoles() {
        // Arrange
        manager.watchAssignments();
        manager.setRoles(Set.of("crawl", "search"));
        manager.stopAll();

        // Act
        assignments.put("node-1", "crawl,index,search");

        // Assert
        assertTrue(manager.activeRoles().isEmpty());
        assertFalse(crawl.isRunning());
        assertFalse(index.isRunning());
        assertFalse(search.isRunning());
    }

    @Test
    void outOfOrderListenerEventReadsLatestStoreValueInsteadOfReverting() {
        // Arrange
        List<BiConsumer<String, String>> listeners = new CopyOnWriteArrayList<>();
        KeyValueStore<String, String> backing = new InMemoryCoordination().map("backing");
        KeyValueStore<String, String> delayedEventsStore = new KeyValueStore<>() {
            @Override public String get(String key) { return backing.get(key); }
            @Override public String put(String key, String value) { return backing.put(key, value); }
            @Override public String putIfAbsent(String key, String value) { return backing.putIfAbsent(key, value); }
            @Override public boolean replace(String key, String expected, String updated) { return backing.replace(key, expected, updated); }
            @Override public String remove(String key) { return backing.remove(key); }
            @Override public boolean remove(String key, String expected) { return backing.remove(key, expected); }
            @Override public boolean containsKey(String key) { return backing.containsKey(key); }
            @Override public Map<String, String> entries() { return backing.entries(); }
            @Override public java.util.Collection<String> values() { return backing.values(); }
            @Override public Set<String> keys() { return backing.keys(); }
            @Override public int size() { return backing.size(); }
            @Override public void clear() { backing.clear(); }
            @Override public void addChangeListener(BiConsumer<String, String> listener) { listeners.add(listener); }
        };

        RoleManager reorderedManager = new RoleManager("node-1", delayedEventsStore);
        reorderedManager.register(crawl);
        reorderedManager.register(index);
        reorderedManager.register(search);
        reorderedManager.watchAssignments();
        reorderedManager.setRoles(Set.of("search"));
        backing.put("node-1", "index");

        // Act: deliver newer event first, then stale delayed event ("crawl") while backing holds "index"
        for (BiConsumer<String, String> listener : listeners) {
            listener.accept("node-1", "index");
            listener.accept("node-1", "crawl");
        }

        // Assert
        assertEquals(Set.of("index"), reorderedManager.activeRoles());
        assertFalse(crawl.isRunning());
        assertTrue(index.isRunning());
    }

    @Test
    void stopFailureInOneRoleDoesNotPreventStoppingRemainingRoles() {
        // Arrange
        Role brokenCrawl = new Role() {
            private final AtomicBoolean running = new AtomicBoolean(false);
            @Override public String name() { return "crawl"; }
            @Override public void start() { running.set(true); }
            @Override public void stop() {
                running.set(false);
                throw new IllegalStateException("simulated stop failure");
            }
            @Override public boolean isRunning() { return running.get(); }
        };
        RoleManager isolatedManager = new RoleManager("node-1", new InMemoryCoordination().map("isolated"));
        isolatedManager.register(brokenCrawl);
        isolatedManager.register(index);
        isolatedManager.register(search);
        isolatedManager.setRoles(Set.of("crawl", "index", "search"));

        // Act
        isolatedManager.stopAll();

        // Assert
        assertTrue(isolatedManager.activeRoles().isEmpty());
        assertFalse(index.isRunning());
        assertFalse(search.isRunning());
    }

    @Test
    void isActiveDoesNotBlockWhileStatusesWaitsOnSlowBrokerCheck() throws Exception {
        CountDownLatch enteredStatus = new CountDownLatch(1);
        CountDownLatch releaseStatus = new CountDownLatch(1);
        Role slowIndex = new Role() {
            private final AtomicBoolean running = new AtomicBoolean(false);
            @Override public String name() { return "index"; }
            @Override public void start() { running.set(true); }
            @Override public void stop() { running.set(false); }
            @Override public boolean isRunning() { return running.get(); }
            @Override public Map<String, Object> status() {
                enteredStatus.countDown();
                try {
                    releaseStatus.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return Map.of("running", running.get(), "brokerReachable", false);
            }
        };

        RoleManager concurrentManager = new RoleManager("node-1", new InMemoryCoordination().map("role-assignments"));
        concurrentManager.register(crawl);
        concurrentManager.register(slowIndex);
        concurrentManager.register(search);
        concurrentManager.setRoles(Set.of("search"));

        Thread statusCaller = new Thread(concurrentManager::statuses, "status-caller");
        statusCaller.start();
        try {
            assertTrue(enteredStatus.await(2, TimeUnit.SECONDS), "statuses() should invoke slowIndex.status()");
            long t0 = System.nanoTime();
            assertTrue(concurrentManager.isActive("search"));
            assertEquals(Set.of("search"), concurrentManager.activeRoles());
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
            assertTrue(elapsedMs < 500, "isActive()/activeRoles() must not block on statuses(), took " + elapsedMs + "ms");
        } finally {
            releaseStatus.countDown();
            statusCaller.join(2_000);
        }
    }
}
