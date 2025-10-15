using System;
using System.Collections.Generic;
using System.IO.Pipes;
using System.IO;
using System.Text.Json;
using System.Threading;
using GDotnet.Reader.Api.DAL;
using GDotnet.Reader.Api.Protocol.Gx;

static class SenderApp
{
    static GClient clientConn;
    static NamedPipeClientStream pipeClient;
    static StreamWriter writer;

    static void Main()
    {
        eConnectionAttemptEventStatusType status;

        clientConn = new GClient();

        // Open serial port connection (adjust COM port as needed)
        if (!clientConn.OpenSerial("COM3:115200", 3000, out status))
        {
            Console.WriteLine("Connect failure.");
            Console.ReadKey();
            return;
        }

        Console.WriteLine("Connected to RFID reader.");

        // Setup Named Pipe Client
        pipeClient = new NamedPipeClientStream(".", "rfid_pipe", PipeDirection.Out);
        Console.WriteLine("Connecting to pipe server...");
        pipeClient.Connect();
        writer = new StreamWriter(pipeClient) { AutoFlush = true };
        Console.WriteLine("Connected to pipe server.");

        // Subscribe to tag event
        clientConn.OnEncapedTagEpcLog += OnEncapedTagEpcLog;
        clientConn.OnEncapedTagEpcOver += OnEncapedTagEpcOver;

        // Stop any current operation
        var msgBaseStop = new MsgBaseStop();
        clientConn.SendSynMsg(msgBaseStop);

        if (msgBaseStop.RtCode == 0)
            Console.WriteLine("Stop successful.");
        else
            Console.WriteLine("Stop error.");

        // Start inventory on 4 antennas with TID read
        var msgBaseInventoryEpc = new MsgBaseInventoryEpc
        {
            AntennaEnable = (uint)(eAntennaNo._1 | eAntennaNo._2 | eAntennaNo._3 | eAntennaNo._4),
            InventoryMode = (byte)eInventoryMode.Inventory,
            ReadTid = new ParamEpcReadTid
            {
                Mode = (byte)eParamTidMode.Auto,
                Len = 6
            }
        };

        clientConn.SendSynMsg(msgBaseInventoryEpc);

        if (msgBaseInventoryEpc.RtCode == 0)
            Console.WriteLine("Inventory EPC started successfully.");
        else
            Console.WriteLine("Inventory EPC start error.");

        Console.WriteLine("Reading tags... Press any key to stop.");
        Console.ReadKey();

        // Stop reading
        clientConn.SendSynMsg(msgBaseStop);

        if (msgBaseStop.RtCode == 0)
            Console.WriteLine("Stop successful.");
        else
            Console.WriteLine("Stop error.");

        // Cleanup
        writer.Dispose();
        pipeClient.Dispose();
        clientConn.Close();

        Console.WriteLine("Connection closed. Press any key to exit.");
        Console.ReadKey();
    }

    // Event handler: called for each tag read
    static void OnEncapedTagEpcLog(EncapedLogBaseEpcInfo msg)
    {
        if (msg != null && msg.logBaseEpcInfo.Result == 0)
        {
            var tagInfo = new
            {
                Reader = msg.reader,
                AntennaId = msg.logBaseEpcInfo.AntId,
                EPC = msg.logBaseEpcInfo.Epc,
                TID = msg.logBaseEpcInfo.Tid
            };

            string json = JsonSerializer.Serialize(tagInfo);

            // Send JSON via pipe (thread safe to use writer here)
            try
            {
                writer.WriteLine(json);
            }
            catch (IOException ex)
            {
                Console.WriteLine("Pipe write error: " + ex.Message);
            }

            // Optional: also print to console
            Console.WriteLine("Sent: " + json);
        }
    }

    static void OnEncapedTagEpcOver(EncapedLogBaseEpcOver msg)
    {
        Console.WriteLine("EPC log over.");
    }
}
