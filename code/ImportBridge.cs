// Chrome native messaging, compiled as a windowless application.
// Only two fixed notifications are accepted. No command, URL or file path from Chrome.
using System;
using System.Diagnostics;
using System.IO;
using System.Text;
using System.Threading;

internal static class ImportBridge {
    static int Main() {
        try {
            var input = new BinaryReader(Console.OpenStandardInput());
            int length = input.ReadInt32();
            if (length != 4 && length != 7) return 2;
            var bytes = input.ReadBytes(length);
            if (bytes.Length != length) return 2;
            string message = Encoding.ASCII.GetString(bytes);
            if (message != "\"tx\"" && message != "\"chips\"") return 2;
            string kind = message == "\"tx\"" ? "tx" : "chips";
            string root = File.ReadAllText(Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "root.txt")).Trim();
            int status = 1;
            using (var gate = new Mutex(false, @"Local\Invest.Download." + kind)) {
                try {
                    if (!gate.WaitOne(TimeSpan.FromMinutes(4))) return 3;
                } catch (AbandonedMutexException) {}
                try {
                    var start = new ProcessStartInfo {
                        FileName = Path.Combine(root, @".venv\Scripts\python.exe"),
                        Arguments = "-B import_event.py " + kind,
                        WorkingDirectory = Path.Combine(root, "code"),
                        UseShellExecute = false, CreateNoWindow = true,
                        WindowStyle = ProcessWindowStyle.Hidden
                    };
                    using (var child = Process.Start(start)) {
                        child.WaitForExit();
                        status = child.ExitCode;
                    }
                } finally { gate.ReleaseMutex(); }
            }
            var output = new BinaryWriter(Console.OpenStandardOutput());
            var reply = Encoding.ASCII.GetBytes(status == 0 ? "true" : "false");
            output.Write(reply.Length);
            output.Write(reply);
            output.Flush();
            return status;
        } catch { return 1; }
    }
}
