import java.io.*;
import java.net.Socket;

public class Bench {
    public static void main(String[] args) throws Exception {
        String topic = args[0];
        int partitions = Integer.parseInt(args[1]);
        int n = Integer.parseInt(args[2]);

        try (Socket s = new Socket("localhost", 9092);
             PrintWriter out = new PrintWriter(s.getOutputStream(), true);
             BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()))) {

            // 1. Create the topic with the requested number of partitions
            out.println("{\"type\":\"create-topic\",\"topic\":\"" + topic
                      + "\",\"partitions\":\"" + partitions + "\"}");
            Thread.sleep(500); // give the broker a moment to create the log files

            // 2. Send n messages, waiting for each ACK
            long start = System.nanoTime();
            for (int i = 0; i < n; i++) {
                out.println("{\"type\":\"produce\",\"topic\":\"" + topic
                          + "\",\"message\":\"msg-" + i + "\",\"key\":\"\"}");
                in.readLine();
            }
            double secs = (System.nanoTime() - start) / 1e9;

            // 3. Report the result
            System.out.printf("partitions=%d, messages=%d, time=%.2fs, throughput=%.0f msg/s%n",
                              partitions, n, secs, n / secs);
        }
    }
}