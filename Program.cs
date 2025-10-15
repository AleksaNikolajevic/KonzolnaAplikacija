using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Pipes;
using System.Text.Json;
using System.Threading;
using GDotnet.Reader.Api.DAL;
using GDotnet.Reader.Api.Protocol.Gx;

static class SenderApp
{
    static GClient clientConn;
    static List<StreamWriter> connectedClients = new List<StreamWriter>();
    static object clientLock = new object();
    static bool running = true;
    const string PipeName = "rfid_multi_pipe"; // ✅ Pipe name used by clients

    static void Main()
    {
        try
        {
            clientConn = new GClient();
            eConnectionAttemptEventStatusType status;

            // Open RFID reader connection
            if (!clientConn.OpenSerial("COM3:115200", 3000, out status))
            {
                Console.WriteLine("Connect failure.");
                Console.ReadKey();
                return;
            }

            Console.WriteLine("Connected to RFID reader.");

            // Start named pipe server
            StartPipeServer();

            // Subscribe to tag read events
            clientConn.OnEncapedTagEpcLog += OnEncapedTagEpcLog;
            clientConn.OnEncapedTagEpcOver += OnEncapedTagEpcOver;

            // Stop any ongoing operations
            var msgBaseStop = new MsgBaseStop();
            clientConn.SendSynMsg(msgBaseStop);
            Console.WriteLine("Stopped previous operations.");

            // Start inventory operation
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
            running = false;

            Console.WriteLine("Stopping and cleaning up...");

            // Dispose clients
            lock (clientLock)
            {
                foreach (var writer in connectedClients)
                {
                    try { writer.Dispose(); } catch { }
                }
                connectedClients.Clear();
            }

            clientConn.Close();
            Console.WriteLine("Connection closed. Press any key to exit.");
            Console.ReadKey();
        }
        catch (Exception ex)
        {
            Console.WriteLine("Unhandled exception: " + ex.Message);
        }
    }

    static void StartPipeServer()
    {
        ThreadPool.QueueUserWorkItem(_ =>
        {
            while (running)
            {
                try
                {
                    var serverStream = new NamedPipeServerStream(
                        PipeName,
                        PipeDirection.Out,
                        NamedPipeServerStream.MaxAllowedServerInstances,
                        PipeTransmissionMode.Message,
                        PipeOptions.Asynchronous
                    );

                    serverStream.WaitForConnection();
                    Console.WriteLine("Client connected.");

                    var writer = new StreamWriter(serverStream) { AutoFlush = true };

                    lock (clientLock)
                    {
                        connectedClients.Add(writer);
                    }

                    // Monitor the connection in a background thread
                    ThreadPool.QueueUserWorkItem(__ =>
                    {
                        try
                        {
                            while (running && serverStream.IsConnected)
                            {
                                Thread.Sleep(1000);
                            }
                        }
                        catch { }

                        Console.WriteLine("Client disconnected.");
                        lock (clientLock)
                        {
                            if (connectedClients.Contains(writer))
                            {
                                try { writer.Dispose(); } catch { }
                                connectedClients.Remove(writer);
                            }
                        }
                    });
                }
                catch (IOException ioEx)
                {
                    Console.WriteLine("Pipe IO error: " + ioEx.Message);
                }
                catch (Exception ex)
                {
                    Console.WriteLine("Pipe server error: " + ex.Message);
                }
            }
        });
    }

    static void BroadcastToClients(string message)
    {
        lock (clientLock)
        {
            for (int i = connectedClients.Count - 1; i >= 0; i--)
            {
                try
                {
                    connectedClients[i].WriteLine(message);
                }
                catch
                {
                    Console.WriteLine("Client write failed. Removing client...");
                    try { connectedClients[i].Dispose(); } catch { }
                    connectedClients.RemoveAt(i);
                }
            }
        }
    }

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

            BroadcastToClients(json);
            Console.WriteLine("Sent: " + json);
        }
    }

    static void OnEncapedTagEpcOver(EncapedLogBaseEpcOver msg)
    {
        Console.WriteLine("EPC log over.");
    }
}
