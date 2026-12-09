// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License").
// You may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

using AwsWrapperDataProvider.Dialect.MySqlConnector;
using AwsWrapperDataProvider.Driver.Plugins.Failover;
using AwsWrapperDataProvider.EntityFrameworkCore.MySqlConnector.RelationalConnectionDialects;
using Microsoft.EntityFrameworkCore;

namespace MySqlEntityFrameworkExample;

public class MySqlEntityFrameworkExample
{
    private static readonly DbContextOptions<ProductDbContext> Options = CreateDbContextOptions();

    public static async Task Main(string[] args)
    {
        // Load relevant DbConnection dialect
        MySqlConnectorDialectLoader.Load();

        // To register a custom EF Core MySQL provider dialect, call RegisterDialect
        // before configuring the DbContext. The first argument is the assembly name
        // prefix of the provider's options extension.
        // RelationalConnectionDialectProvider.RegisterDialect(
        //     "MyCustom.EntityFrameworkCore.MySql",
        //     myCustomDialectInstance);

        var start = DateTime.UtcNow;
        var threshold = TimeSpan.FromMinutes(5);

        int i = 0;
        try
        {
            // Keep inserting data for 5 minutes.
            while (DateTime.UtcNow - start < threshold)
            {
                var product = new Product
                {
                    Name = $"Product{i}",
                    Price = 29.99m + i,
                    CreatedAt = DateTime.UtcNow,
                };

                await InsertProduct(product);
                i++;
            }
        }
        catch (FailoverSuccessException ex)
        {
            // Exception should be a FailoverSuccessException if failover occurred.
            // For more information regarding FailoverSuccessException please visit the driver's documentation.
            Console.WriteLine($"Failover completed successfully: {ex.Message}");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error occurred: {ex.Message}");
        }
    }

    private static async Task InsertProduct(Product product)
    {
        await using var context = new ProductDbContext(Options);
        context.Products.Add(product);
        await context.SaveChangesAsync();
    }

    private static DbContextOptions<ProductDbContext> CreateDbContextOptions()
    {
        const string connectionString = "Server=<endpoint>;" +
                                        "Database=<db name>;" +
                                        "User Id=<user>;" +
                                        "Password=<password>;";

        // The wrapper reads this string, including wrapper settings such as Plugins. The MySQL
        // EF Core provider parses its own string and rejects keys it does not recognize, so it
        // gets connectionString, which has the same settings without the wrapper ones.
        const string wrapperConnectionString = connectionString +
                                               "Plugins=failover,initialConnection;";

        return new DbContextOptionsBuilder<ProductDbContext>()
            .UseAwsWrapperMySql(
                wrapperConnectionString,
                wrappedOptions => wrappedOptions.UseMySql(
                    connectionString,
                    new MySqlServerVersion("9.0.0")))
            .Options;
    }
}
