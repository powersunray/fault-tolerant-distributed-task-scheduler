package vn.edu.hcmut.distsys.worker;

public final class DemoTaskExecutor {
    public String execute(String payload) throws InterruptedException {
        if (payload == null || payload.isBlank()) throw new IllegalArgumentException("Task payload is empty");
        String[] parts = payload.strip().split("\\s+");
        return switch (parts[0]) {
            case "SLEEP" -> {
                requireLength(parts, 2);
                int milliseconds = bounded(parts[1], 0, 60000);
                Thread.sleep(milliseconds);
                yield "Slept " + milliseconds + " ms";
            }
            case "FIBONACCI" -> {
                requireLength(parts, 2);
                int n = bounded(parts[1], 0, 92);
                long previous = 0;
                long current = 1;
                for (int i = 2; i <= n; i++) {
                    long next = previous + current;
                    previous = current;
                    current = next;
                }
                yield Long.toString(n == 0 ? 0 : current);
            }
            case "PRIME_COUNT" -> {
                requireLength(parts, 3);
                int lower = bounded(parts[1], 0, 1000000);
                int upper = bounded(parts[2], lower, 1000000);
                boolean[] composite = new boolean[upper + 1];
                for (int p = 2; p <= upper / p; p++) {
                    if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
                    if (!composite[p]) {
                        for (int multiple = p * p; multiple <= upper; multiple += p) composite[multiple] = true;
                    }
                }
                int count = 0;
                for (int value = Math.max(2, lower); value <= upper; value++) {
                    if (!composite[value]) count++;
                }
                yield Integer.toString(count);
            }
            default -> throw new IllegalArgumentException("Unknown task type: " + parts[0]);
        };
    }

    private int bounded(String value, int minimum, int maximum) {
        int number = Integer.parseInt(value);
        if (number < minimum || number > maximum) {
            throw new IllegalArgumentException("Argument must be between " + minimum + " and " + maximum);
        }
        return number;
    }

    private void requireLength(String[] parts, int length) {
        if (parts.length != length) throw new IllegalArgumentException("Invalid argument count for " + parts[0]);
    }
}
