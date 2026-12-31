using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace Macbeth.Server;

/// <summary>
/// The certificate of <c>Macbeth:Https:Auto</c>: self-signed, made once and kept in <c>tls/http.pem</c> and
/// <c>tls/http-key.pem</c> of the data directory. Clients trust the first file.
/// </summary>
public static class GeneratedCertificate
{
    private const int Days = 825;

    public static X509Certificate2 LoadOrCreate(string directory, IEnumerable<string> names)
    {
        var certificateFile = Path.Combine(directory, "http.pem");
        var keyFile = Path.Combine(directory, "http-key.pem");
        if (File.Exists(certificateFile) && File.Exists(keyFile))
        {
            var kept = Load(certificateFile, keyFile);
            if (kept.NotAfter > DateTime.Now.AddDays(30)) return kept;
            kept.Dispose();
        }

        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest("CN=MACBETH", key, HashAlgorithmName.SHA256);
        var alternative = new SubjectAlternativeNameBuilder();
        alternative.AddDnsName("localhost");
        alternative.AddIpAddress(IPAddress.Loopback);
        alternative.AddIpAddress(IPAddress.IPv6Loopback);
        foreach (var name in names.Append(Environment.MachineName).Select(n => n.Trim()).Distinct(StringComparer.OrdinalIgnoreCase))
        {
            if (IPAddress.TryParse(name, out var address)) alternative.AddIpAddress(address);
            else if (name.Length > 0 && name.All(c => char.IsAsciiLetterOrDigit(c) || c is '-' or '.')) alternative.AddDnsName(name);
        }

        request.CertificateExtensions.Add(alternative.Build());
        request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension([new Oid("1.3.6.1.5.5.7.3.1")], false)); // server authentication
        using var made = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(Days - 1));

        Directory.CreateDirectory(directory);
        File.Delete(certificateFile); // never a new certificate beside an old key
        var options = new FileStreamOptions { Mode = FileMode.Create, Access = FileAccess.Write };
        if (!OperatingSystem.IsWindows()) options.UnixCreateMode = UnixFileMode.UserRead | UnixFileMode.UserWrite;
        using (var writer = new StreamWriter(keyFile, options)) writer.Write(key.ExportPkcs8PrivateKeyPem());
        File.WriteAllText(certificateFile, made.ExportCertificatePem());
        return Load(certificateFile, keyFile);
    }

    // Windows does not serve TLS with a key read from PEM: it has to go through PKCS#12.
    private static X509Certificate2 Load(string certificateFile, string keyFile)
    {
        using var pem = X509Certificate2.CreateFromPemFile(certificateFile, keyFile);
        return X509CertificateLoader.LoadPkcs12(pem.Export(X509ContentType.Pkcs12), null);
    }
}
