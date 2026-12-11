package com.fourbytees.worker.http;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.http.ApiErrors;
import com.fourbytees.common.node.NodeIdentity;
import com.fourbytees.common.spi.Coordination;
import com.fourbytees.worker.role.RoleManager;
import io.javalin.Javalin;
import io.javalin.http.Context;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Dynamic role inspection and live reassignment endpoints: {@code GET/POST/PUT /internal/roles}.
 */
final class RoleManagementRoutes {
    private final NodeIdentity identity;
    private final Coordination coordination;
    private final RoleManager roles;
    private final WorkerHttpSupport http;

    RoleManagementRoutes(NodeIdentity identity, Coordination coordination, RoleManager roles, WorkerHttpSupport http) {
        this.identity = identity;
        this.coordination = coordination;
        this.roles = roles;
        this.http = http;
    }

    void register(Javalin app) {
        app.get("/internal/roles", this::getRoles);
        app.post("/internal/roles", this::setRoles);
        app.put("/internal/roles", this::setRoles);
    }

    private void getRoles(Context ctx) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("nodeId", identity.nodeId());
        body.put("active", roles.activeRoles());
        body.put("status", roles.statuses());
        body.put("assignments", coordination.<String, String>map(SystemConstants.MAP_ROLE_ASSIGNMENTS).entries());
        http.json(ctx, 200, body);
    }

    @SuppressWarnings("unchecked")
    private void setRoles(Context ctx) {
        String rolesParam = ctx.queryParam("roles");
        String rawTarget = ctx.queryParam("node");
        if (rawTarget != null && !rawTarget.isEmpty() && rawTarget.isBlank()) {
            http.json(ctx, 400, ApiErrors.badRequest("Parameter 'node' must not be blank."));
            return;
        }
        String target = rawTarget == null ? null : rawTarget.trim();
        Set<String> wanted = null;
        if (rolesParam != null) {
            wanted = RoleManager.parse(rolesParam);
        } else if (ctx.body() != null && !ctx.body().isBlank()) {
            try {
                Map<String, Object> parsed = http.gson().fromJson(ctx.body(), Map.class);
                Object list = parsed == null ? null : parsed.get("roles");
                if (list instanceof List<?> items) {
                    wanted = new TreeSet<>();
                    for (Object item : items) {
                        if (item == null) {
                            http.json(ctx, 400, ApiErrors.badRequest("Role names must not be null."));
                            return;
                        }
                        String normalized = String.valueOf(item).trim().toLowerCase(Locale.ROOT);
                        if (!normalized.isEmpty()) {
                            wanted.add(normalized);
                        }
                    }
                }
                if ((target == null || target.isEmpty()) && parsed != null && parsed.containsKey("node")
                        && parsed.get("node") != null) {
                    String bodyNode = String.valueOf(parsed.get("node"));
                    if (bodyNode.isBlank()) {
                        http.json(ctx, 400, ApiErrors.badRequest("Field 'node' must not be blank."));
                        return;
                    }
                    target = bodyNode.trim();
                }
            } catch (RuntimeException e) {
                http.json(ctx, 400, ApiErrors.badRequest("Body must be JSON like {\"roles\":[\"crawl\"]}."));
                return;
            }
        }
        if (wanted == null) {
            http.json(ctx, 400, ApiErrors.badRequest("Pass ?roles=crawl,index,search or a JSON body {\"roles\":[...]}."));
            return;
        }
        try {
            if (target == null || target.isEmpty() || target.equals(identity.nodeId())) {
                Set<String> active = roles.setRoles(wanted);
                http.json(ctx, 200, Map.of("nodeId", identity.nodeId(), "active", active));
            } else {
                roles.assignTo(target, wanted);
                http.json(ctx, 202, Map.of("node", target, "requested", wanted,
                        "message", "Assignment written; the target node applies it when it sees the change."));
            }
        } catch (IllegalArgumentException e) {
            http.json(ctx, 400, ApiErrors.badRequest(e.getMessage()));
        }
    }
}
