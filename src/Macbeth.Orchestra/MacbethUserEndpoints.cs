using Macbeth.Core.Security;
using Macbeth.Orchestra.Auth;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Routing;

namespace Macbeth.Orchestra;

/// <summary>The accounts of the administration pages and HTTP API. Every call, reading included, is for administrators.</summary>
public static class MacbethUserEndpoints
{
    public sealed record UserRequest(string? Password, string? Role);

    public static RouteGroupBuilder MapMacbethUsers(this RouteGroupBuilder api)
    {
        var users = api.MapGroup("/users").AddEndpointFilter(AdministratorsOnly);

        users.MapGet("", async ([FromServices] LocalUserService accounts, CancellationToken ct) =>
            Results.Ok(new { users = (await accounts.ListAsync(ct)).Select(a => new { name = a.Name, role = a.Role.ToString(), mustChangePassword = a.MustChangePassword }) }));

        users.MapPut("/{name}", async ([FromServices] LocalUserService accounts, string name, UserRequest request, CancellationToken ct) =>
        {
            if (request.Role is not (nameof(ApiRole.Admin) or nameof(ApiRole.Reader)))
            {
                return Results.BadRequest(new { error = "The role is Admin or Reader." });
            }

            var newRole = Enum.Parse<ApiRole>(request.Role);
            var error = request.Password is null
                ? await accounts.SetRoleAsync(name, newRole, ct)
                : await accounts.SetAsync(name, request.Password, newRole, ct);
            return error is null ? Results.NoContent() : Results.BadRequest(new { error });
        });

        users.MapDelete("/{name}", async ([FromServices] LocalUserService accounts, string name, CancellationToken ct) =>
        {
            try
            {
                return await accounts.DeleteAsync(name, ct) ? Results.NoContent() : Results.NotFound();
            }
            catch (ArgumentException ex)
            {
                return Results.BadRequest(new { error = ex.Message });
            }
        });

        return api;
    }

    // The group already asked for a key or a session; readers may not even list accounts.
    private static async ValueTask<object?> AdministratorsOnly(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        var http = context.HttpContext;
        var keys = (ApiKeyStore)http.RequestServices.GetService(typeof(ApiKeyStore))!;
        if (!keys.TryValidate(http.Request.Headers["X-Api-Key"].FirstOrDefault(), out var role)
            && http.RequestServices.GetService(typeof(SessionStore)) is SessionStore sessions
            && await sessions.ValidateAsync(MacbethAuthEndpoints.BearerToken(http.Request), http.RequestAborted) is { } session
            && http.RequestServices.GetService(typeof(LocalUserService)) is LocalUserService accounts
            && await accounts.FindAsync(session.User, http.RequestAborted) is { } account)
        {
            role = account.Role;
        }

        return role == ApiRole.Admin ? await next(context) : Results.StatusCode(StatusCodes.Status403Forbidden);
    }
}
