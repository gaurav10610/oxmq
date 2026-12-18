package io.oxmq.lua;

/**
 * Enumeration of all custom OxMQ extension Lua scripts (Apache 2.0).
 * <p>
 * These scripts are isolated in {@code lua/extensions/} to preserve 100% unmodified
 * upstream synchronization with open-source BullMQ scripts in {@code lua/}.
 * Each filename suffix {@code -N.lua} matches {@link #getNumberOfKeys()}.
 */
public enum ExtensionLuaScript {
    ADD_GROUP_JOB("lua/extensions/addGroupJob-9.lua", 9),
    MOVE_TO_ACTIVE_GROUP("lua/extensions/moveToActiveGroup-8.lua", 8),
    MOVE_TO_ACTIVE_BATCH("lua/extensions/moveToActiveBatch-8.lua", 8),
    MOVE_TO_ACTIVE_BATCH_GROUP("lua/extensions/moveToActiveBatchGroup-8.lua", 8),
    DECREMENT_GROUP_ACTIVE("lua/extensions/decrementGroupActive-5.lua", 5),
    PAUSE_GROUP("lua/extensions/pauseGroup-3.lua", 3),
    RESUME_GROUP("lua/extensions/resumeGroup-6.lua", 6),
    DELETE_GROUP("lua/extensions/deleteGroup-6.lua", 6),
    SET_GROUP_RATE_LIMIT("lua/extensions/setGroupRateLimit-4.lua", 4),
    GET_GROUPS_BY_STATUS("lua/extensions/getGroupsByStatus-1.lua", 1),
    GET_GROUP_JOBS("lua/extensions/getGroupJobs-2.lua", 2),
    REPAIR_GROUP("lua/extensions/repairGroup-6.lua", 6);

    private final String resourcePath;
    private final int numberOfKeys;

    ExtensionLuaScript(String resourcePath, int numberOfKeys) {
        this.resourcePath = resourcePath;
        this.numberOfKeys = numberOfKeys;
    }

    public String getResourcePath() {
        return resourcePath;
    }

    public int getNumberOfKeys() {
        return numberOfKeys;
    }
}
