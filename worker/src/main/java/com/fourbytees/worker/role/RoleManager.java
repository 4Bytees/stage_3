package com.fourbytees.worker.role;

import com.fourbytees.common.role.Role;
import com.fourbytees.common.spi.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

public class RoleManager {
    private static final Logger log = LoggerFactory.getLogger(RoleManager.class);

    private final String nodeId;
    private final Map<String, Role> roles = new ConcurrentHashMap<>();
    private final List<String> roleOrder = new CopyOnWriteArrayList<>();
    private final KeyValueStore<String, String> assignments;
    private final Object transitionLock = new Object();
    private final List<Consumer<Set<String>>> changeListeners = new CopyOnWriteArrayList<>();
    private volatile boolean stopped;

    public RoleManager(String nodeId, KeyValueStore<String, String> assignments) {
        this.nodeId = nodeId;
        this.assignments = assignments;
    }

    public void register(Role role) {
        synchronized (transitionLock) {
            if (!roles.containsKey(role.name())) {
                roleOrder.add(role.name());
            }
            roles.put(role.name(), role);
        }
    }

    public void addChangeListener(Consumer<Set<String>> listener) {
        if (listener != null) {
            changeListeners.add(listener);
        }
    }

    public void watchAssignments() {
        assignments.addChangeListener((key, value) -> {
            if (!nodeId.equals(key) || value == null || stopped) {
                return;
            }
            Set<String> updated = null;
            synchronized (transitionLock) {
                if (stopped) {
                    return;
                }
                String latestRaw = assignments.get(nodeId);
                String effectiveRaw = latestRaw != null ? latestRaw : value;
                try {
                    Set<String> wanted = parse(effectiveRaw);
                    if (!wanted.equals(activeRoles())) {
                        log.info("Role assignment for this node changed to {}", wanted);
                        updated = apply(wanted);
                    }
                } catch (RuntimeException e) {
                    log.warn("Ignoring invalid role assignment '{}': {}", effectiveRaw, e.getMessage());
                }
            }
            if (updated != null) {
                notifyListeners(updated);
            }
        });
    }

    public Set<String> setRoles(Set<String> wanted) {
        Objects.requireNonNull(wanted, "Role set must not be null");
        Set<String> result;
        synchronized (transitionLock) {
            stopped = false;
            result = apply(wanted);
            assignments.put(nodeId, String.join(",", result));
        }
        notifyListeners(result);
        return result;
    }

    public void assignTo(String targetNodeId, Set<String> wanted) {
        Objects.requireNonNull(wanted, "Role set must not be null");
        validate(wanted);
        if (nodeId.equals(targetNodeId)) {
            setRoles(wanted);
        } else {
            assignments.put(targetNodeId, String.join(",", new TreeSet<>(wanted)));
        }
    }

    private Set<String> apply(Set<String> wanted) {
        synchronized (transitionLock) {
            validate(wanted);
            for (String name : roleOrder) {
                Role role = roles.get(name);
                if (role != null && !wanted.contains(name) && role.isRunning()) {
                    log.info("Stopping role {}", name);
                    stopRoleSafely(name, role);
                }
            }
            for (String name : roleOrder) {
                Role role = roles.get(name);
                if (role != null && wanted.contains(name) && !role.isRunning()) {
                    log.info("Starting role {}", name);
                    role.start();
                }
            }
            return activeRoles();
        }
    }

    private static void stopRoleSafely(String name, Role role) {
        try {
            role.stop();
        } catch (RuntimeException e) {
            log.warn("Failed to stop role {}: {}", name, e.toString());
        }
    }

    private void notifyListeners(Set<String> active) {
        Set<String> snapshot = Set.copyOf(active);
        for (Consumer<Set<String>> listener : changeListeners) {
            try {
                listener.accept(snapshot);
            } catch (RuntimeException e) {
                log.warn("Role change listener failed for active roles {}: {}", snapshot, e.toString());
            }
        }
    }

    private void validate(Set<String> wanted) {
        for (String role : wanted) {
            if (!roles.containsKey(role)) {
                throw new IllegalArgumentException("Unknown role '" + role + "'. Valid roles: " + roleOrder);
            }
        }
    }

    public Set<String> activeRoles() {
        Set<String> active = new LinkedHashSet<>();
        for (String name : roleOrder) {
            Role role = roles.get(name);
            if (role != null && role.isRunning()) {
                active.add(name);
            }
        }
        return active;
    }

    public boolean isActive(String role) {
        Role r = roles.get(role);
        return r != null && r.isRunning();
    }

    public Role role(String name) {
        return roles.get(name);
    }

    public Map<String, Map<String, Object>> statuses() {
        Map<String, Map<String, Object>> out = new LinkedHashMap<>();
        for (String name : roleOrder) {
            Role role = roles.get(name);
            if (role != null) {
                out.put(name, role.status());
            }
        }
        return out;
    }

    public void stopAll() {
        synchronized (transitionLock) {
            stopped = true;
            for (String name : roleOrder) {
                Role role = roles.get(name);
                if (role != null && role.isRunning()) {
                    stopRoleSafely(name, role);
                }
            }
        }
        notifyListeners(Set.of());
    }

    public static Set<String> parse(String csv) {
        Set<String> out = new LinkedHashSet<>();
        if (csv == null || csv.isBlank()) {
            return out;
        }
        for (String part : csv.split(",")) {
            String role = part.trim().toLowerCase(Locale.ROOT);
            if (!role.isEmpty()) out.add(role);
        }
        return out;
    }
}
