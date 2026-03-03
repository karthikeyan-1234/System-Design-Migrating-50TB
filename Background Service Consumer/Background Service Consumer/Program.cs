using Confluent.Kafka;

using Newtonsoft.Json.Linq;

using Npgsql;

using System.Text;

var consumerConfig = new ConsumerConfig
{
    BootstrapServers = "localhost:9092",
    GroupId = "accounts-consumer-group",
    AutoOffsetReset = AutoOffsetReset.Earliest,
    EnableAutoCommit = false
};

var targetConnection =
    "Host=localhost;Port=5434;Username=postgres;Password=postgres;Database=targetdb";

using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
consumer.Subscribe("dbserver1.public.accounts");

Console.WriteLine("Consumer started...");

while (true)
{
    var result = consumer.Consume();

    if (result?.Message?.Value == null)
        continue;

    var payload = JObject.Parse(result.Message.Value);
    var after = payload["after"];

    if (after == null)
        continue;

    var id = after["id"]?.ToString();
    var owner = after["owner_name"]?.ToString();

    var balance = 0m;


    var balanceObj = after["balance"];
    if (balanceObj != null && balanceObj.Type == JTokenType.Object)
    {
        var scale = (int)balanceObj["scale"]!;
        var valueBase64 = balanceObj["value"]?.ToString();
        if (!string.IsNullOrEmpty(valueBase64))
        {
            var bytes = Convert.FromBase64String(valueBase64);
            var bigInt = new System.Numerics.BigInteger(bytes);
            // Handle potential sign extension for negative values
            if (bytes.Length > 0 && bytes[0] > 127) bigInt = ~(-bigInt);
            var divisor = Math.Pow(10, scale);
            balance = (decimal)bigInt / (decimal)divisor;
        }
    }
    else
    {
        balance = 0m; // or handle null
    }


    await using var conn = new NpgsqlConnection(targetConnection);
    await conn.OpenAsync();

    var cmd = new NpgsqlCommand(@"
        INSERT INTO accounts (id, owner_name, balance, updated_at)
        VALUES (@id, @owner, @balance, NOW())
        ON CONFLICT (id)
        DO UPDATE SET
            owner_name = EXCLUDED.owner_name,
            balance = EXCLUDED.balance,
            updated_at = NOW();
    ", conn);

    cmd.Parameters.AddWithValue("id", Guid.Parse(id!));
    cmd.Parameters.AddWithValue("owner", owner!);
    cmd.Parameters.AddWithValue("balance", balance);

    await cmd.ExecuteNonQueryAsync();

    consumer.Commit(result);

    Console.WriteLine($"Upserted {id}");
}