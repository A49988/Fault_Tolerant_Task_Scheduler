package isel.cd.tp2.scheduler;

import isel.cd.tp2.grpc.TaskDef;

public class TaskRecord {
    private final TaskDef definition;
    private final long t0;
    private long k;

    public TaskRecord(TaskDef definition, long t0) {
        this(definition, t0, 1);
    }

    public TaskRecord(TaskDef definition, long t0, long k) {
        this.definition = definition;
        this.t0 = t0;
        this.k = k;
    }

    public TaskDef getDefinition() {
        return definition;
    }

    public long getT0() {
        return t0;
    }

    public long getK() {
        return k;
    }

    public void incrementK() {
        this.k++;
    }
}