using Macbeth.Orchestra.Secrets;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Routing;

namespace Macbeth.Orchestra;

/// <summary>
/// Admin endpoints for named secrets (cluster credentials, registry logins). Values are never returned:
/// the API reports names and whether a secret exists. These routes are added to the protected /api/v1 group.
/// </summary>
public static class MacbethSecretEndpoints
{
    public sealed record SecretValueRequest(string Value);

    public static RouteGroupBuilder MapMacbethSecrets(this RouteGroupBuilder api)
    {
        api.MapGet("/secrets", async ([FromServices] ISecretStore secrets, CancellationToken ct) =>
            Results.Ok(new { names = (await secrets.ListNamesAsync(ct)).Where(n => !n.StartsWith(Auth.LoginThrottle.StorePrefix, StringComparison.Ordinal) && !n.StartsWith(Auth.SecretSessionBackend.StorePrefix, StringComparison.Ordinal)) }));

        api.MapPut("/secrets/{name}", async ([FromServices] ISecretStore secrets, string name, SecretValueRequest request, CancellationToken ct) =>
        {
            if (string.IsNullOrEmpty(request.Value))
            {
                return Results.BadRequest(new { error = "value is required" });
            }

            try
            {
                SecretNames.Validate(name);
                await secrets.SetAsync(name, request.Value, ct);
                return Results.Ok(new { name, stored = true });
            }
            catch (ArgumentException ex)
            {
                return Results.BadRequest(new { error = ex.Message });
            }
        });

        api.MapDelete("/secrets/{name}", async ([FromServices] ISecretStore secrets, string name, CancellationToken ct) =>
        {
            try
            {
                return await secrets.DeleteAsync(name, ct) ? Results.NoContent() : Results.NotFound();
            }
            catch (ArgumentException ex)
            {
                return Results.BadRequest(new { error = ex.Message });
            }
        });

        return api;
    }
}
