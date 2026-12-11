package isel.cd.tp2.common;

import com.fasterxml.jackson.annotation.JsonProperty;

public record JobMessage(
        @JsonProperty("exec_id") String execId,
        @JsonProperty("task_id") String taskId,
        @JsonProperty("type") String type,
        @JsonProperty("scheduled_time") long scheduledTime,
        @JsonProperty("input_dir") String inputDir
) {}