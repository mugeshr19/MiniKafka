import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;

public class MultiBench {
    public static void main(String[] args) throws Exception {
        String topic = args[0];
        int partitions = Integer.parseInt(args[1]);
        int threads = Integer.parseInt(args[2]);
        int perThread = Integer.parseInt(args[3]);

        // Create the topic once, before any producer threads start
        try (Socket s = new Socket("localhost", 9092);
             PrintWriter out = new PrintWriter(s.getOutputStream(), true)) {
            out.println("{\"type\":\"create-topic\",\"topic\":\"" + topic
                      + "\",\"partitions\":\"" + partitions + "\"}");
        }
        Thread.sleep(500);

        Thread[] workers = new Thread[threads];
        long start = System.nanoTime();

        for (int t = 0; t < threads; t++) {
            final int id = t;
            workers[t] = new Thread(() -> {
                // Each thread opens its own connection, so the broker serves them in parallel
                try (Socket s = new Socket("localhost", 9092);
                     PrintWriter out = new PrintWriter(s.getOutputStream(), true);
                     BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()))) {
                    for (int i = 0; i < perThread; i++) {
                        out.println("{\"type\":\"produce\",\"topic\":\"" + topic
                                  + "\",\"message\":\"t" + id + "-" + i + "\",\"key\":\"\"}");
                        in.readLine(); // wait for ACK
                    }
                } catch (Exception e) {
                    e.printStackTrace();
                }
            });
            workers[t].start();
        }
        for (Thread w : workers) w.join();

        double secs = (System.nanoTime() - start) / 1e9;
        long total = (long) threads * perThread;
        System.out.printf("partitions=%d, threads=%d, messages=%d, time=%.2fs, throughput=%.0f msg/s%n",
                          partitions, threads, total, secs, total / secs);
    }
}