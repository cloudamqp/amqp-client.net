using BenchmarkDotNet.Running;

using CloudAMQP.Amqp.Benchmarks;

if (args.Length > 0 && args[0] == "throughput")
    await Throughput.RunAsync(args[1..]);
else
    BenchmarkSwitcher.FromAssembly(typeof(Micro).Assembly).Run(args);
