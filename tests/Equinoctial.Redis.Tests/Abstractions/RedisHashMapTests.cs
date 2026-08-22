using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Equinoctial.Redis.Abstractions;
using Xunit;
using Xunit.Abstractions;

namespace Equinoctial.Redis.Tests.Abstractions;

public sealed class RedisHashMapTests : IAsyncLifetime
{
    private readonly ITestOutputHelper _output;
    private RedisClient? _client;
    private string _hashKey = string.Empty;
    private bool _redisAvailable;

    public RedisHashMapTests(ITestOutputHelper output)
    {
        _output = output;
    }

    public async Task InitializeAsync()
    {
        try
        {
            _client = new RedisClient(TestRedis.HostPort);
            _hashKey = $"test:hash:{Guid.NewGuid()}";
            var pong = await _client.Server.PingAsync();
            _redisAvailable = pong == "PONG";
        }
        catch
        {
            _redisAvailable = false;
        }
    }

    public async Task DisposeAsync()
    {
        if (_client != null)
        {
            await _client.Keys.DelAsync(_hashKey);
            await _client.DisposeAsync();
        }
    }

    private void SkipIfNoRedis()
    {
        if (!_redisAvailable)
            throw new SkipException("Redis server not available");
    }

    public class TestPerson
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
        public string Email { get; set; } = string.Empty;
        public int Age { get; set; }
    }

    public class PersonWithCustomFields
    {
        public int Id { get; set; }

        [RedisField("full_name")]
        public string Name { get; set; } = string.Empty;

        [RedisField("email_address")]
        public string Email { get; set; } = string.Empty;

        [RedisIgnore]
        public string InternalData { get; set; } = string.Empty;
    }

    public class Address
    {
        public string Street { get; set; } = string.Empty;
        public string City { get; set; } = string.Empty;
        public string ZipCode { get; set; } = string.Empty;
    }

    public class PersonWithAddress
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
        public Address HomeAddress { get; set; } = new();
        public Address? WorkAddress { get; set; }
    }

    public class Company
    {
        public string Name { get; set; } = string.Empty;
        public Address Headquarters { get; set; } = new();
    }

    public class Employee
    {
        public int Id { get; set; }
        public string Name { get; set; } = string.Empty;
        public Company Employer { get; set; } = new();
    }

    [Fact]
    public async Task SetAndGet_String_ReturnsValue()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);

        await hash.SetFieldAsync("name", "John");
        var result = await hash.GetFieldAsync("name");

        Assert.Equal("John", result);
    }

    [Fact]
    public async Task SetAndGet_MultipleFields_ReturnsAll()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);

        await hash.SetFieldsAsync(new Dictionary<string, string>
        {
            ["field1"] = "value1",
            ["field2"] = "value2",
            ["field3"] = "value3"
        });

        var all = await hash.GetAllAsync();

        Assert.Equal(3, all.Count);
        Assert.Equal("value1", all["field1"]);
        Assert.Equal("value2", all["field2"]);
        Assert.Equal("value3", all["field3"]);
    }

    [Fact]
    public async Task GetField_NonExistent_ReturnsNull()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);

        var result = await hash.GetFieldAsync("notexists");

        Assert.Null(result);
    }

    [Fact]
    public async Task FieldExists_ExistingField_ReturnsTrue()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);

        await hash.SetFieldAsync("exists", "value");
        var exists = await hash.FieldExistsAsync("exists");

        Assert.True(exists);
    }

    [Fact]
    public async Task DeleteField_ExistingField_RemovesField()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);

        await hash.SetFieldAsync("toremove", "value");
        await hash.DeleteFieldAsync("toremove");
        var exists = await hash.FieldExistsAsync("toremove");

        Assert.False(exists);
    }

    [Fact]
    public async Task GetFieldCount_ReturnsCount()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);

        await hash.SetFieldAsync("a", "1");
        await hash.SetFieldAsync("b", "2");
        await hash.SetFieldAsync("c", "3");

        var count = await hash.GetFieldCountAsync();

        Assert.Equal(3, count);
    }

    [Fact]
    public async Task GetFieldNames_ReturnsAllNames()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);

        await hash.SetFieldAsync("x", "1");
        await hash.SetFieldAsync("y", "2");

        var names = await hash.GetFieldNamesAsync();

        Assert.Contains("x", names);
        Assert.Contains("y", names);
    }

    [Fact]
    public async Task IncrementField_IncrementsIntValue()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);

        await hash.SetFieldAsync("counter", "5");
        var result = await hash.IncrementFieldAsync("counter", 3);

        Assert.Equal(8, result);
    }

    [Fact]
    public async Task SetObject_MapsPropertiesToFields()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);
        var person = new TestPerson { Id = 1, Name = "Alice", Email = "alice@test.com", Age = 25 };

        await hash.SetObjectAsync(person);

        var all = await hash.GetAllAsync();
        Assert.Equal("1", all["Id"]);
        Assert.Equal("Alice", all["Name"]);
        Assert.Equal("alice@test.com", all["Email"]);
        Assert.Equal("25", all["Age"]);
    }

    [Fact]
    public async Task GetObject_MapsFieldsToProperties()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);

        await hash.SetFieldsAsync(new Dictionary<string, string>
        {
            ["Id"] = "2",
            ["Name"] = "Bob",
            ["Email"] = "bob@test.com",
            ["Age"] = "30"
        });

        var person = await hash.GetObjectAsync<TestPerson>();

        Assert.NotNull(person);
        Assert.Equal(2, person.Id);
        Assert.Equal("Bob", person.Name);
        Assert.Equal("bob@test.com", person.Email);
        Assert.Equal(30, person.Age);
    }

    [Fact]
    public async Task SetObject_WithCustomFieldNames_UsesAttributes()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);
        var person = new PersonWithCustomFields 
        { 
            Id = 1, 
            Name = "Charlie", 
            Email = "charlie@test.com",
            InternalData = "should not be stored"
        };

        await hash.SetObjectAsync(person);

        var all = await hash.GetAllAsync();
        Assert.Equal("Charlie", all["full_name"]);
        Assert.Equal("charlie@test.com", all["email_address"]);
        Assert.False(all.ContainsKey("InternalData"));
    }

    [Fact]
    public async Task GetObject_WithCustomFieldNames_MapsCorrectly()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);

        await hash.SetFieldsAsync(new Dictionary<string, string>
        {
            ["Id"] = "3",
            ["full_name"] = "Diana",
            ["email_address"] = "diana@test.com"
        });

        var person = await hash.GetObjectAsync<PersonWithCustomFields>();

        Assert.NotNull(person);
        Assert.Equal(3, person.Id);
        Assert.Equal("Diana", person.Name);
        Assert.Equal("diana@test.com", person.Email);
        Assert.Equal(string.Empty, person.InternalData);
    }

    [Fact]
    public async Task UpdateFieldsFromObject_UpdatesOnlyChangedFields()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);
        var person = new TestPerson { Id = 1, Name = "Eve", Email = "eve@old.com", Age = 20 };
        await hash.SetObjectAsync(person);

        var updated = new TestPerson { Id = 1, Name = "Eve", Email = "eve@new.com", Age = 21 };
        await hash.UpdateFieldsAsync(person, updated);

        var result = await hash.GetObjectAsync<TestPerson>();
        Assert.Equal("eve@new.com", result!.Email);
        Assert.Equal(21, result.Age);
    }

    [Fact]
    public async Task Clear_RemovesHash()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);

        await hash.SetFieldAsync("field", "value");
        await hash.ClearAsync();

        var count = await hash.GetFieldCountAsync();
        Assert.Equal(0, count);
    }

    [Fact]
    public async Task SetExpiry_SetsHashExpiry()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);

        await hash.SetFieldAsync("field", "value");
        await hash.SetExpiryAsync(TimeSpan.FromMilliseconds(100));
        await Task.Delay(200);

        var count = await hash.GetFieldCountAsync();
        Assert.Equal(0, count);
    }

    [Fact]
    public async Task GetTimeToLive_ReturnsRemainingTime()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);

        await hash.SetFieldAsync("field", "value");
        await hash.SetExpiryAsync(TimeSpan.FromSeconds(10));
        var ttl = await hash.GetTimeToLiveAsync();

        Assert.NotNull(ttl);
        Assert.True(ttl.Value.TotalSeconds > 5);
    }

    [Fact]
    public async Task SetObject_WithNestedObject_FlattensToFields()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);
        var person = new PersonWithAddress
        {
            Id = 1,
            Name = "John",
            HomeAddress = new Address
            {
                Street = "123 Main St",
                City = "New York",
                ZipCode = "10001"
            }
        };

        await hash.SetObjectAsync(person);

        var all = await hash.GetAllAsync();
        Assert.Equal("1", all["Id"]);
        Assert.Equal("John", all["Name"]);
        Assert.Equal("123 Main St", all["HomeAddress:Street"]);
        Assert.Equal("New York", all["HomeAddress:City"]);
        Assert.Equal("10001", all["HomeAddress:ZipCode"]);
    }

    [Fact]
    public async Task GetObject_WithNestedObject_ReconstructsFromFields()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);

        await hash.SetFieldsAsync(new Dictionary<string, string>
        {
            ["Id"] = "2",
            ["Name"] = "Jane",
            ["HomeAddress:Street"] = "456 Oak Ave",
            ["HomeAddress:City"] = "Boston",
            ["HomeAddress:ZipCode"] = "02101"
        });

        var person = await hash.GetObjectAsync<PersonWithAddress>();

        Assert.NotNull(person);
        Assert.Equal(2, person.Id);
        Assert.Equal("Jane", person.Name);
        Assert.NotNull(person.HomeAddress);
        Assert.Equal("456 Oak Ave", person.HomeAddress.Street);
        Assert.Equal("Boston", person.HomeAddress.City);
        Assert.Equal("02101", person.HomeAddress.ZipCode);
    }

    [Fact]
    public async Task SetObject_WithDeeplyNestedObject_FlattensCorrectly()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);
        var employee = new Employee
        {
            Id = 100,
            Name = "Alice",
            Employer = new Company
            {
                Name = "TechCorp",
                Headquarters = new Address
                {
                    Street = "1 Tech Plaza",
                    City = "San Francisco",
                    ZipCode = "94105"
                }
            }
        };

        await hash.SetObjectAsync(employee);

        var all = await hash.GetAllAsync();
        Assert.Equal("100", all["Id"]);
        Assert.Equal("Alice", all["Name"]);
        Assert.Equal("TechCorp", all["Employer:Name"]);
        Assert.Equal("1 Tech Plaza", all["Employer:Headquarters:Street"]);
        Assert.Equal("San Francisco", all["Employer:Headquarters:City"]);
        Assert.Equal("94105", all["Employer:Headquarters:ZipCode"]);
    }

    [Fact]
    public async Task GetObject_WithDeeplyNestedObject_ReconstructsCorrectly()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);

        await hash.SetFieldsAsync(new Dictionary<string, string>
        {
            ["Id"] = "200",
            ["Name"] = "Bob",
            ["Employer:Name"] = "GlobalInc",
            ["Employer:Headquarters:Street"] = "500 World St",
            ["Employer:Headquarters:City"] = "Chicago",
            ["Employer:Headquarters:ZipCode"] = "60601"
        });

        var employee = await hash.GetObjectAsync<Employee>();

        Assert.NotNull(employee);
        Assert.Equal(200, employee.Id);
        Assert.Equal("Bob", employee.Name);
        Assert.NotNull(employee.Employer);
        Assert.Equal("GlobalInc", employee.Employer.Name);
        Assert.NotNull(employee.Employer.Headquarters);
        Assert.Equal("500 World St", employee.Employer.Headquarters.Street);
        Assert.Equal("Chicago", employee.Employer.Headquarters.City);
        Assert.Equal("60601", employee.Employer.Headquarters.ZipCode);
    }

    [Fact]
    public async Task SetObject_WithNullNestedObject_SkipsNullFields()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);
        var person = new PersonWithAddress
        {
            Id = 3,
            Name = "Carol",
            HomeAddress = new Address { Street = "789 Pine Rd", City = "Seattle", ZipCode = "98101" },
            WorkAddress = null
        };

        await hash.SetObjectAsync(person);

        var all = await hash.GetAllAsync();
        Assert.Equal("3", all["Id"]);
        Assert.True(all.ContainsKey("HomeAddress:Street"));
        Assert.False(all.ContainsKey("WorkAddress:Street"));
    }

    [Fact]
    public async Task GetObject_WithMissingNestedFields_LeavesNestedObjectDefault()
    {
        SkipIfNoRedis();
        var hash = new RedisHashMap(_client!, _hashKey);

        await hash.SetFieldsAsync(new Dictionary<string, string>
        {
            ["Id"] = "4",
            ["Name"] = "Dave"
        });

        var person = await hash.GetObjectAsync<PersonWithAddress>();

        Assert.NotNull(person);
        Assert.Equal(4, person.Id);
        Assert.Equal("Dave", person.Name);
        Assert.NotNull(person.HomeAddress);
        Assert.Equal(string.Empty, person.HomeAddress.Street);
    }

    [Fact]
    public void HashMapper_ToHashEntries_FlattensNestedObjects()
    {
        var person = new PersonWithAddress
        {
            Id = 5,
            Name = "Eve",
            HomeAddress = new Address { Street = "100 Test Lane", City = "Austin", ZipCode = "78701" }
        };

        var entries = RedisHashMapper.ToHashEntries(person);

        Assert.Equal("5", entries["Id"]);
        Assert.Equal("Eve", entries["Name"]);
        Assert.Equal("100 Test Lane", entries["HomeAddress:Street"]);
        Assert.Equal("Austin", entries["HomeAddress:City"]);
        Assert.Equal("78701", entries["HomeAddress:ZipCode"]);
    }

    [Fact]
    public void HashMapper_FromHashEntries_ReconstructsNestedObjects()
    {
        var entries = new Dictionary<string, string?>
        {
            ["Id"] = "6",
            ["Name"] = "Frank",
            ["HomeAddress:Street"] = "200 Unit Blvd",
            ["HomeAddress:City"] = "Denver",
            ["HomeAddress:ZipCode"] = "80201"
        };

        var person = RedisHashMapper.FromHashEntries<PersonWithAddress>(entries);

        Assert.Equal(6, person.Id);
        Assert.Equal("Frank", person.Name);
        Assert.Equal("200 Unit Blvd", person.HomeAddress.Street);
        Assert.Equal("Denver", person.HomeAddress.City);
        Assert.Equal("80201", person.HomeAddress.ZipCode);
    }

    [Fact]
    public void HashMapper_GetChangedFields_DetectsNestedChanges()
    {
        var oldPerson = new PersonWithAddress
        {
            Id = 7,
            Name = "Grace",
            HomeAddress = new Address { Street = "Old Street", City = "Portland", ZipCode = "97201" }
        };

        var newPerson = new PersonWithAddress
        {
            Id = 7,
            Name = "Grace",
            HomeAddress = new Address { Street = "New Street", City = "Portland", ZipCode = "97201" }
        };

        var changed = RedisHashMapper.GetChangedFields(oldPerson, newPerson);

        Assert.Single(changed);
        Assert.Equal("New Street", changed["HomeAddress:Street"]);
    }
}
