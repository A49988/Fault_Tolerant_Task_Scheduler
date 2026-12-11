package isel.cd.tp2.common;

import com.fasterxml.jackson.annotation.JsonProperty;

public record ResultMessage(
        @JsonProperty("exec_id") String execId,
        @JsonProperty("task_id") String taskId,
        @JsonProperty("state") String state,
        @JsonProperty("worker") String worker,
        @JsonProperty("result_path") String resultPath,
        @JsonProperty("error") String error
) {}