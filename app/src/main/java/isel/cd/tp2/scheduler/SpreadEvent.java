package isel.cd.tp2.scheduler;

import isel.cd.tp2.grpc.Execution;
import isel.cd.tp2.grpc.TaskDef;

import java.util.List;

public record SpreadEvent(
        Type type,
        TaskSnapshot task,
        String taskId,
        String execId,
        long scheduledTime,
        boolean periodic,
        String state,
        String resultPath,
        String error,
        String worker,
        List<TaskSnapshot> allTasks,
        List<ExecutionSnapshot> allExecutions
) {
    public enum Type {
        REGISTER,
        TRIGGER,
        DISPATCHED,
        FINAL_STATE,
        STATE_TRANSFER
    }

    public record TaskSnapshot(
            String id,
            String type,
            int intervalSeconds,
            String inputDir,
            long t0,
            long k
    ) {
        public static TaskSnapshot fromRecord(TaskRecord record) {
            TaskDef d = record.getDefinition();
            return new TaskSnapshot(
                    d.getId(), d.getType(), d.getIntervalSeconds(),
                    d.getInputDir(), record.getT0(), record.getK()
            );
        }

        public TaskRecord toRecord() {
            TaskDef def = TaskDef.newBuilder()
                    .setId(id)
                    .setType(type)
                    .setIntervalSeconds(intervalSeconds)
                    .setInputDir(inputDir)
                    .build();
            return new TaskRecord(def, t0, k);
        }
    }

    public record ExecutionSnapshot(
            String execId,
            String taskId,
            long scheduledTime,
            String state,
            String resultPath,
            String error
    ) {
        public static ExecutionSnapshot fromProto(Execution e) {
            return new ExecutionSnapshot(
                    e.getExecId(), e.getTaskId(), e.getScheduledTime(),
                    e.getState(), e.getResultPath(), e.getError()
            );
        }

        public Execution toProto() {
            return Execution.newBuilder()
                    .setExecId(execId)
                    .setTaskId(taskId)
                    .setScheduledTime(scheduledTime)
                    .setState(state)
                    .setResultPath(resultPath != null ? resultPath : "")
                    .setError(error != null ? error : "")
                    .build();
        }
    }

    public static SpreadEvent register(TaskDef def, long t0) {
        TaskSnapshot snap = new TaskSnapshot(
                def.getId(), def.getType(), def.getIntervalSeconds(), def.getInputDir(), t0, 1L);
        return new SpreadEvent(Type.REGISTER, snap, def.getId(), null, 0L, false,
                null, null, null, null, null, null);
    }

    public static SpreadEvent trigger(String taskId, long scheduledTime) {
        return new SpreadEvent(Type.TRIGGER, null, taskId, taskId + "-" + scheduledTime,
                scheduledTime, false, null, null, null, null, null, null);
    }

    public static SpreadEvent dispatched(String execId, String taskId, long scheduledTime, boolean periodic) {
        return new SpreadEvent(Type.DISPATCHED, null, taskId, execId, scheduledTime, periodic,
                "DISPATCHED", "", "", null, null, null);
    }

    public static SpreadEvent finalState(
            String execId, String taskId, String state, String resultPath, String error, String worker) {
        return new SpreadEvent(Type.FINAL_STATE, null, taskId, execId, 0L, false,
                state, resultPath, error, worker, null, null);
    }

    public static SpreadEvent stateTransfer(List<TaskSnapshot> tasks, List<ExecutionSnapshot> executions) {
        return new SpreadEvent(Type.STATE_TRANSFER, null, null, null, 0L, false,
                null, null, null, null, tasks, executions);
    }
}