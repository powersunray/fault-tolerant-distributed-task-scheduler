package vn.edu.hcmut.distsys.worker;

import vn.edu.hcmut.distsys.proto.Task;

public interface TaskReporter {
    boolean started(Task task) throws InterruptedException;
    boolean completed(Task task, boolean success, String result) throws InterruptedException;
}
