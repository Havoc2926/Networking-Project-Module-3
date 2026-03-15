import client.*;

import java.nio.ByteBuffer;
import java.io.IOException;
import java.nio.charset.Charset;
import java.util.*;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import javax.print.DocFlavor;

/**
 * This is just some example code to show you how to interact
 * with the server using the provided client and two queues.
 * Feel free to modify this code in any way you like!
 */

public class MyProtocol {

    // The host to connect to. Set this to localhost when using the audio interface tool.
    private static String SERVER_IP = "netsys.ewi.utwente.nl"; //"127.0.0.1";
    // The port to connect to. 8954 for the simulation server.
    private static int SERVER_PORT = 8954;
    // The frequency to use.
    private static int frequency = 1000;
    // View the simulator at https://netsys.ewi.utwente.nl/integrationproject/
    // The token you received for your frequency range
    String token = "java-05-YSFX9VU75083HGIR6J";

    private BlockingQueue<Message> receivedQueue;
    private BlockingQueue<Message> sendingQueue;
    private BlockingQueue<Message> waitingQueue;

    private static int ID;
    private boolean isBusy;

    private boolean waitingForAck = false;

    private int expectedAckNumber = 0;

    private int retryCount = 0;
    private List<Integer> allIDs = new ArrayList<>();

    private HashMap<Integer, int[]> routingTable = new HashMap<>();
    private HashMap<Integer, Integer> TCPmap = new HashMap<>();


    public MyProtocol(String server_ip, int server_port, int frequency) {
        receivedQueue = new LinkedBlockingQueue<Message>();
        sendingQueue = new LinkedBlockingQueue<Message>();
        waitingQueue = new LinkedBlockingQueue<Message>();
        new Client(SERVER_IP, SERVER_PORT, frequency, token, receivedQueue, sendingQueue); // Give the client the Queues to use

        new receiveThread(receivedQueue).start(); // Start thread to handle received messages!


        // handle sending from stdin from this thread.
        try {
            ByteBuffer temp = ByteBuffer.allocate(1024);
            int read = 0;
            int new_line_offset = 0;

            //            System.out.println("You can use the following commands: ");
            //            System.out.println("Enter \"SHOW_NODES\" to get a list of all available nodes in the network.");
            //            System.out.println("Enter \"destinationNodeId~message\" to send a whisper message to one node with 'destinationNodeId' being the id of the node you want to send to. Put -2 in this value to send a broadcast.");

            while (true) {
                read = System.in.read(temp.array()); // Get data from stdin, hit enter to send!
                if (read > 0) {
                    if (temp.get(read - 1) == '\n' || temp.get(read - 1) == '\r') new_line_offset = 1; //Check if last char is a return or newline so we can strip it
                    if (read > 1 && (temp.get(read - 2) == '\n' || temp.get(read - 2) == '\r'))
                        new_line_offset = 2; //Check if second to last char is a return or newline so we can strip it
                    ByteBuffer toSend = ByteBuffer.allocate(read - new_line_offset); // copy data without newline / returns
                    toSend.put(temp.array(), 0, read - new_line_offset); // enter data without newline / returns
                    Message msg;


                    switch(messageParser(toSend)) {

                        case 0:
                            parseSentIdMessage(isIdMessage(toSend));
                            msg = new Message(MessageType.DATA, toSend);
                            sendMessageWithCSMA(msg);

                            new RoutingTableSender(sendingQueue, routingTable).start();
                            break;

                        case 1:
                            printAllNodes();
                            break;
                        case 2:
                            System.out.println("You can use the following commands: ");
                            System.out.println("Enter \"SHOW_NODES\" to get a list of all available nodes in the network.");
                            System.out.println("Enter \"destinationNodeId~message\" to send a whisper message to one node with 'destinationNodeId' being the id of the node you want to send to. Put -2 in this value to send a broadcast.");
                            break;
                        case 3:
                            List<String> packetContents = messageContentParser(toSend);

                            ByteBuffer msgToSend = ByteBuffer.allocate(
                                    packetContents.get(1).length());
                            msgToSend.put(packetContents.get(1).getBytes());
                            int dest = Integer.parseInt(packetContents.get(0));
                            for (int destination : routingTable.keySet()) {
                                if (destination != ID && (dest == -2 || dest == destination)) {
                                    List<int[]> packets = packetBuilder(ID, destination,
                                                                        routingTable.get(destination)[1],
                                                                        msgToSend.flip(), false, false);
                                    int i = 0;
                                    for (int[] packet : packets) {
                                        System.out.println("sent packet number " + ( i + 1) + " to " + destination);
                                        i += 1;
                                        sendPacket(packet);
                                    }
                                }
                            }
                    }


                }
            }
        } catch (InterruptedException | IOException e) {
            System.exit(2);
        }
    }

    public static void main(String args[]) {
        if (args.length > 0) {
            frequency = Integer.parseInt(args[0]);
            ID = Integer.parseInt(args[1]);
        }
        new MyProtocol(SERVER_IP, SERVER_PORT, frequency);
    }

    public class RoutingTableSender extends Thread {

        private BlockingQueue<Message> sendingQueue;
        private HashMap<Integer, int[]> routingTable;

        public RoutingTableSender(BlockingQueue<Message> sendingQueue, HashMap<Integer, int[]> routingTable) {
            this.sendingQueue = sendingQueue;
            this.routingTable = routingTable;
        }

        @Override
        public void run() {
            while (true) {

                // Convert routing table to a string or byte buffer

                handleChannelStatus();
                // Send the routing table
                try {
                    if(routingTable.keySet().size() != 4){
                        String routingString = generateRoutingString();
                        sendRoutingString(routingString);
                    }

                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }

                // Sleep for 5 seconds before sending again
                try {
                    Thread.sleep(20000); // Sleep for 20 seconds
                } catch (InterruptedException e) {
                    e.printStackTrace();
                    // Handle interruption if needed
                }
            }
        }

        private String generateRoutingString() {
            for (int id : allIDs) {
                if(id == ID){
                    routingTable.put(id, new int[]{0, id});

                }
                else{
                    routingTable.put(id, new int[]{1, id});
                }

            }
            StringBuilder routingString = new StringBuilder();
            for (Map.Entry<Integer, int[]> entry : routingTable.entrySet()) {
                int id = entry.getKey();
                int[] data = entry.getValue();
                routingString.append(id).append(data[0]).append(data[1]);
            }
            return routingString.toString();
        }

        private void sendRoutingString(String routingString) throws InterruptedException {
            ByteBuffer data = ByteBuffer.wrap(routingString.getBytes());

            for(int[] packet: packetBuilder(ID, -2, 0, data, true, false)){
                sendPacket(packet);
            }
        }
    }

    private class receiveThread extends Thread {
        private BlockingQueue<Message> receivedQueue;

        public receiveThread(BlockingQueue<Message> receivedQueue) {
            super();
            this.receivedQueue = receivedQueue;
        }

        public void printByteBuffer(ByteBuffer bytes, int bytesLength) {
            for (int i = 0; i < bytesLength; i++) {
                System.out.print(Byte.toString(bytes.get(i)) + " ");
            }
            System.out.println();
        }

        public void run() {

            List<Message> receivedMessages = new ArrayList<>();

            while (true) {

                try {
                    Message m = receivedQueue.take();
                    if (m.getType() == MessageType.BUSY) {
                        //System.out.println("BUSY");
                        isBusy = true;
                    } else if (m.getType() == MessageType.FREE) {
                        //System.out.println("FREE");
                        isBusy = false;
                    } else if (m.getType() == MessageType.DATA) {
                        if (isIdMessage(m.getData()) != null) {
                            parseReceivedIdMessage(isIdMessage(m.getData()));
                        }

                        else{
                            receivedMessages.add(m);
                            if (!moreExpected(receivedMessages)) {
                                if(packetHandler(receivedMessages) != null){
                                    String[] message = packetHandler(receivedMessages);
                                    System.out.println("Message received from client (" + message[0] + "): " + message[1]);
                                }

                                receivedMessages = new ArrayList<>();

                            }
                        }
                        //printByteBuffer( m.getData(), m.getData().capacity() ); //Just print the data
                    } else if (m.getType() == MessageType.DATA_SHORT) {

                        //printByteBuffer( m.getData(), m.getData().capacity() ); //Just print the data
                    } else if (m.getType() == MessageType.DONE_SENDING) {
                        //System.out.println("DONE_SENDING");
                    } else if (m.getType() == MessageType.HELLO) {
                        System.out.println("--------------------------------------------------------------------");
                        System.out.println("Hello! Welcome to Scuba Chat, your go to chat application when under the seas.");
                    } else if (m.getType() == MessageType.SENDING) {
                        //System.out.println("SENDING");
                    } else if (m.getType() == MessageType.END) {
                        System.out.println("END");
                        System.exit(0);
                    } else if (m.getType() == MessageType.TOKEN_ACCEPTED) {
                        System.out.println("To start, pls enter your id in the format \"MY_ID:x\" with x being your id.");
                    } else if (m.getType() == MessageType.TOKEN_REJECTED) {
                        System.out.println("Token Rejected!");
                    }

                } catch (InterruptedException e) {
                    System.err.println("Failed to take from queue: " + e);
                }
            }
        }
    }


    public int messageParser(ByteBuffer data){
        data.flip();
        data.limit(data.capacity());
        String message = "";
        if (data.remaining() > 0) {
            byte[] bytes = new byte[data.remaining()];
            data.get(bytes);
            message = new String(bytes);
        }
        if (isIdMessage(data) != null){
            return 0;
        }
        else if(message.equals("SHOW_NODES")){
            return 1;
        }
        else if (message.equals("HELP")){
            return 2;
        }
        return 3;

    }
    public String isIdMessage(ByteBuffer data) {
        data.flip();
        data.limit(data.capacity());
        if (data.remaining() > 0) {
            byte[] bytes = new byte[data.remaining()];
            data.get(bytes);
            String message = new String(bytes);
            if (message.startsWith("MY_ID:")) {
                return message;
            }
        }
        return null;
    }

    private void sendMessageWithCSMA(Message msg) throws InterruptedException {
        if(!isBusy){
            sendingQueue.put(msg);
        }
        else{
            //System.out.println("Channel busy, putting message into wait queue.");
            waitingQueue.put(msg);
        }
    }

    private void handleChannelStatus(){
        if(!isBusy && !waitingQueue.isEmpty()){
            try {
                Message msg = waitingQueue.poll();
                if(msg != null){
                    sendingQueue.put(msg);
                }

            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }

            try{
                TimeUnit.MILLISECONDS.sleep(generateRandomBackoff());
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }

            handleChannelStatus();
        }

    }
    public int generateRandomBackoff(){
        Random rndm = new Random();
        return rndm.nextInt(3000);
    }
    public void parseSentIdMessage(String str) {
        String[] parts = str.split(":");
        ID = Integer.parseInt(String.valueOf(parts[1].charAt(0)));
        allIDs.add(ID);
    }

    public void parseReceivedIdMessage(String str) {
        String[] parts = str.split(":");
        allIDs.add(Integer.parseInt(String.valueOf(parts[1].charAt(0))));
    }


    public List<int[]> packetBuilder(int srcAddress, int destAddress, int intermediaryDestAddress, ByteBuffer data, boolean routingMessage, boolean ack) {
        List<int[]> allPackets = new ArrayList<>();

        final int MAX_PAYLOAD_SIZE = 24;
        int remainingData = data.remaining();
        while (remainingData > 0) {

            int[] singluarPacket = new int[32];

            int bytesLeft = Math.min(remainingData, MAX_PAYLOAD_SIZE);
            ByteBuffer segment = ByteBuffer.allocate(bytesLeft);
            for (int i = 0; i < bytesLeft; i++) {
                segment.position(i);
                segment.put(data.get());
                singluarPacket[i + 8] = segment.get(i);
            }

            remainingData -= bytesLeft;
            int sequenceNumber = 0;
            if(!routingMessage){
                sequenceNumber = TCPmap.get(destAddress);
            }

            if (remainingData > 0) {
                singluarPacket[0] = 1; //flag to show there is more data expected
            } else {
                singluarPacket[0] = 0; // flag to show there is no more data expected
            }
            singluarPacket[1] = bytesLeft; //payloadLength
            singluarPacket[2] = srcAddress; //original source address
            singluarPacket[3] = intermediaryDestAddress; //intermediary destination address
            singluarPacket[4] = destAddress; // final destination address
            singluarPacket[5] = 0;
            if(routingMessage){
                singluarPacket[5] = 1;//flag for message type: 0 for normal message; 1 for routing table; 2 is for ACK
            }
            else if(ack){
                singluarPacket[5] = 2;
            }
            singluarPacket[6] = sequenceNumber + 1; //Sequence number
            singluarPacket[7] = 0; //acknowledgment number

            allPackets.add(singluarPacket);
            TCPmap.put(destAddress, sequenceNumber + 1);

        }
        return allPackets;
    }

    public void sendPacket(int[] packet) {
        byte[] data = new byte[packet.length];
        for (int i = 0; i < packet.length; i++) {
            data[i] = (byte) packet[i];
        }

        ByteBuffer packetBuffer = ByteBuffer.wrap(data);
        Message msg = new Message(MessageType.DATA, packetBuffer);


        try {
            sendMessageWithCSMA(msg);

        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    public void sendAcknowledgement(int[] header) throws InterruptedException {
        int dest = header[2];
        int sequenceNumber = header[6];
        List<int[]> packets = packetBuilder(ID, dest, routingTable.get(dest)[1], ByteBuffer.allocate(24), false, true);
        for(int[] packet: packets){
            sendPacket(packet);
        }
        TCPmap.put(dest, sequenceNumber);

    }

    public List<String> messageContentParser(ByteBuffer data) {
        List<String> messageContents = new ArrayList<>();
        data.flip();
        if (data.remaining() > 0) {
            byte[] bytes = new byte[data.remaining()];
            data.get(bytes);
            String message = new String(bytes);
            String[] parts = message.split("~");
            messageContents.add(parts[0]);
            messageContents.add(parts[1]);
        }
        return messageContents;
    }

    public String[] packetHandler(List<Message> receivedPackets) throws InterruptedException {
        StringBuilder builder = new StringBuilder();
        String finalMessage = "";
        int srcAddress = 0;
        int flag = 0;
        boolean forwarding = true;
        boolean ack = false;
        for (Message packet : receivedPackets) {
            ByteBuffer data = packet.getData();
            data.flip();
            data.limit(data.capacity());
            int[] singlePacketHeader = new int[8];
            if (data.remaining() > 0) {

                for (int i = 0; i < 7; i++) {
                    singlePacketHeader[i] = data.get(i);
                }

                flag = singlePacketHeader[5];

                srcAddress = singlePacketHeader[2];

                byte[] messageBytes = new byte[singlePacketHeader[1]];

                for (int i = 0; i < messageBytes.length; i++) {
                    messageBytes[i] = data.get(i + 8);
                }

                finalMessage += new String(messageBytes);

                if(singlePacketHeader[5] == 0){
                    sendAcknowledgement(singlePacketHeader);
                }
                else if (singlePacketHeader[5] == 2){
                    if(singlePacketHeader[6] != TCPmap.get(singlePacketHeader[2])){
                        TCPmap.put(singlePacketHeader[2], singlePacketHeader[6]);
                        ack = true;
                        System.out.println("Received ack from node " + singlePacketHeader[2] + " for sequence number " + singlePacketHeader[6]);
                    }
                }
                else{
                    forwarding = true;
                }

                if(ID == singlePacketHeader[3] && ID != singlePacketHeader[4] && flag != 1){ //checking if we are the final destination
                    forwarding = true;
                    singlePacketHeader[3] = routingTable.get(singlePacketHeader[4])[1];
                    data = ByteBuffer.wrap(messageBytes);
                    List<int[]> packets = packetBuilder(srcAddress, singlePacketHeader[4], singlePacketHeader[3],data, false, false);

                    for(int[] forwardingPacket : packets){
                        System.out.println("forwarded a data packet from node " + srcAddress + " to node " + ID + " onto final destination " + singlePacketHeader[4]);
                        sendPacket(forwardingPacket);
                    }
                }
                else if(ID != singlePacketHeader[4] && singlePacketHeader[4] != -2){
                    return null;
                }
            }
        }
        if(flag == 1){
            parseRoutingMessage(finalMessage, srcAddress);
            return null;
        }
        if(!forwarding && ack){
            return new String[]{String.valueOf(srcAddress), finalMessage};
        }
        return null;
    }

    public void handleAcknowledgement(Message msg){
        ByteBuffer data = msg.getData();
        int[] packet = new int[2];
        for(int i = 0; i < 2; i ++){
            packet[i] = data.get(i);
        }
        if(ID != packet[0] || packet[1] == TCPmap.get(packet[0])){
            return;
        }
        TCPmap.put(packet[0], packet[1]);
        waitingForAck = false;
        System.out.println("Received ack from node " + packet[0] + " for sequence number " + packet[1]);
    }

    public boolean moreExpected(List<Message> receivedMessages) {
        Message lastMessage = receivedMessages.getLast();
        ByteBuffer data = lastMessage.getData();
        data.flip();
        data.limit(data.capacity());
        int flag = data.get(0);

        return flag != 0;

    }

    public void parseRoutingMessage(String routingString, int srcAddress){
        for(int i = 0; i < routingString.length(); i += 3){
            int dest = Character.getNumericValue(routingString.charAt(i));
            int cost = Character.getNumericValue(routingString.charAt(i + 1));

            routingTable.putIfAbsent(dest, new int[]{cost + 1, srcAddress});
            TCPmap.putIfAbsent(dest, 0);
            if(cost + 1 < routingTable.get(dest)[0]){
                routingTable.put(dest, new int[]{cost + 1, srcAddress});
            }
        }

    }

    public void printAllNodes(){
        System.out.println("The nodes in the network are: ");
        for(Map.Entry<Integer, int[]> entry : routingTable.entrySet()){
            if(entry.getKey() != ID && entry.getValue()[1] != entry.getKey()){
                System.out.println("Node" + entry.getKey() + " can be accessed via " + entry.getValue()[1]);
            }
            else if(entry.getKey() != ID){
                System.out.println("Node " + entry.getKey() + " can be accessed directly.");
            }
        }
    }
}