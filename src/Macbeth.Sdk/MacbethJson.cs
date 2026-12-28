using System.Text.Json;

namespace Macbeth.Sdk;

/// <summary>JSON settings used when reading message payloads: property names match case-insensitively.</summary>
public static class MacbethJson
{
    public static readonly JsonSerializerOptions Options = new() { PropertyNameCaseInsensitive = true };
}
