import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;

import java.net.Socket;

public class Consumer2 {
    static final String CONSUMER_ID = "consumer2";
    static final String GROUP_ID = "groupA";

    public static void main(String[] args){
        try{
            Socket socket = new Socket("localhost",9092);
            System.out.println("connected to broker");
            PrintWriter out = new PrintWriter(socket.getOutputStream(), true);

            String subscribeMessage = "{\"type\":\"consume\"," + "\"consumerId\":\"" + CONSUMER_ID + "\","
            + "\"groupId\":\"" + GROUP_ID + "\","
            + "\"topic\":\"user-events\"," + "\"offset\":\"0\"}";

            out.println(subscribeMessage);

            // Heartbeat thread: tells the broker this consumer is still alive.
            // The broker removes consumers with no heartbeat for 10 seconds.
            Thread heartbeat = new Thread(() -> {
                try{
                    while(true){
                        Thread.sleep(3000);
                        out.println("{\"type\":\"heartbeat\"," + "\"consumerId\":\"" + CONSUMER_ID + "\","
                        + "\"groupId\":\"" + GROUP_ID + "\"}");
                        if(out.checkError()){
                            break; // connection closed, stop sending
                        }
                    }
                }
                catch(InterruptedException e){
                    // thread interrupted, stop sending
                }
            });
            heartbeat.setDaemon(true);
            heartbeat.start();

            BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));

            String data;

            while((data = reader.readLine())!=null){
                System.out.println("Received Event from 2 : " + data);

                if(data.contains("\"type\":\"assignment\"")){
                    System.out.println("New assignment : " + data);
                    continue;
                }

                String topic = extractValue(data,"topic");
                String offsetStr = extractValue(data,"offset");
                String partitionStr = extractValue(data, "partition");
                if(!offsetStr.equals("")){
                    String commitMessage = "{\"type\":\"commit\"," + "\"consumerId\":\"" + CONSUMER_ID + "\","
                    + "\"groupId\":\"" + GROUP_ID + "\","
                    + "\"topic\":\"" + topic + "\"," + "\"partition\":\"" + partitionStr + "\"," + "\"offset\":\"" + offsetStr + "\"}";

                    out.println(commitMessage);

                    System.out.println("Commit offset " + offsetStr);
                }
            }
        }
        catch(Exception e){
            e.printStackTrace();
        }
    }

    public static String extractValue(
        String json,
        String key
    ){
        String search =
            "\"" + key + "\":\"";

        int start =
            json.indexOf(search);

        if(start == -1){
            return "";
        }

        start += search.length();

        int end =
            json.indexOf("\"", start);

        return json.substring(start,end);
    }
}