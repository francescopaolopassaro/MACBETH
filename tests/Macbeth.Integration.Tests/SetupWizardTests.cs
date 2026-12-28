using Macbeth.Core.Security;
using Macbeth.Orchestra.Secrets;
using Macbeth.Orchestra.Setup;

namespace Macbeth.Integration.Tests;

public sealed class SetupWizardTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "macbeth-setup", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_dir))
        {
            Directory.Delete(_dir, recursive: true);
        }
    }

    [Fact]
    public async Task Wizard_in_memory_mode_creates_a_usable_admin_key_and_setup_file()
    {
        var output = new StringWriter();
        var setup = await SetupWizard.RunAsync(new StringReader("1\n"), output, _dir);

        Assert.Equal("memory", setup.Provider);
        Assert.Equal(string.Empty, setup.ProtectedConnectionString);

        // The key is printed once; the setup file keeps only its hash.
        var key = output.ToString().Split([' ', '\r', '\n'], StringSplitOptions.RemoveEmptyEntries).First(t => t.StartsWith("mbk_"));
        var store = new ApiKeyStore();
        store.RegisterHash(setup.AdminKeyHash, ApiRole.Admin);
        Assert.True(store.TryValidate(key, out var role));
        Assert.Equal(ApiRole.Admin, role);
        Assert.DoesNotContain(key, File.ReadAllText(Path.Combine(_dir, SetupStore.FileName)));

        var loaded = SetupStore.Load(_dir);
        Assert.NotNull(loaded);
        Assert.Equal("memory", loaded!.Provider);
    }

    [Fact]
    public async Task Wizard_rejects_an_unknown_database_choice()
    {
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            SetupWizard.RunAsync(new StringReader("9\n"), new StringWriter(), _dir));
    }

    [Fact]
    public void Master_key_from_environment_is_used_when_present()
    {
        var previous = Environment.GetEnvironmentVariable(SetupStore.MasterKeyEnvironmentVariable);
        try
        {
            var key = AesGcmProtector.GenerateKey();
            Environment.SetEnvironmentVariable(SetupStore.MasterKeyEnvironmentVariable, Convert.ToBase64String(key));
            using var fromEnv = SetupStore.LoadMasterKey(_dir, create: false);
            using var direct = new AesGcmProtector(key);
            Assert.Equal("secret", direct.Unprotect(fromEnv.Protect("secret")));
        }
        finally
        {
            Environment.SetEnvironmentVariable(SetupStore.MasterKeyEnvironmentVariable, previous);
        }
    }

    [Fact]
    public async Task Encrypted_secret_store_never_keeps_plaintext()
    {
        using var protector = new AesGcmProtector(AesGcmProtector.GenerateKey());
        var inner = new InMemorySecretStore();
        var secrets = new EncryptedSecretStore(inner, protector);

        await secrets.SetAsync("db.password", "p@ss-w0rd");

        Assert.Equal("p@ss-w0rd", await secrets.GetAsync("db.password"));
        Assert.NotEqual("p@ss-w0rd", await inner.GetAsync("db.password"));
        Assert.Equal(["db.password"], await secrets.ListNamesAsync());
        Assert.True(await secrets.DeleteAsync("db.password"));
        Assert.Null(await secrets.GetAsync("db.password"));
    }

    [Fact]
    public void Secret_names_are_validated()
    {
        Assert.Throws<ArgumentException>(() => SecretNames.Validate("bad name/with slash"));
        SecretNames.Validate("cluster.eu-west_1");
    }
}
