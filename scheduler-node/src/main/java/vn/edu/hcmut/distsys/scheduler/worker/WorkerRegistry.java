package vn.edu.hcmut.distsys.scheduler.worker;

import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public final class WorkerRegistry {
    private final Map<String, WorkerRecord> workers = new HashMap<>();

    public synchronized WorkerRecord register(String workerId, String host, int port) {
        var worker = new WorkerRecord(workerId, host, port, WorkerStatus.HEALTHY);
        workers.put(workerId, worker);
        return worker;
    }

    public synchronized Optional<WorkerRecord> findById(String workerId) {
        return Optional.ofNullable(workers.get(workerId));
    }

    public synchronized List<WorkerRecord> listWorkers() {
        return workers.values().stream().sorted(Comparator.comparing(WorkerRecord::workerId)).toList();
    }

    public synchronized List<WorkerRecord> listHealthyWorkers() {
        return listWorkers().stream().filter(worker -> worker.status() == WorkerStatus.HEALTHY).toList();
    }
}
