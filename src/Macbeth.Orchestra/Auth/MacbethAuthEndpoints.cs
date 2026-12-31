using System.Net;
using Macbeth.Core.Security;
using Macbeth.Orchestra.Secrets;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;

namespace Macbeth.Orchestra.Auth;

/// <summary>
/// Login for the Orchestra UI. These routes sit outside the API-key group.
/// POST /login returns a session token; POST /password changes the password (session required);
/// POST /logout ends the session. Until the default password is changed, the API refuses every other call with 423.
/// </summary>
public static class MacbethAuthEndpoints
{
    public sealed record LoginRequest(string Username, string Password);

    public sealed record ChangePasswordRequest(string CurrentPassword, string NewPassword);

    public static IEndpointRouteBuilder MapMacbethAuth(this IEndpointRouteBuilder app, string prefix = "/api/v1")
    {
        var throttle = new LoginThrottle(store: app.ServiceProvider.GetService<ISecretStore>());
        app.MapPost(prefix + "/auth/login", async ([FromServices] LocalUserService users, [FromServices] SessionStore sessions, HttpContext http, LoginRequest request, CancellationToken ct) =>
        {
            var address = http.Connection.RemoteIpAddress?.ToString() ?? string.Empty;
            var name = request.Username ?? string.Empty;
            if (!await throttle.TryBeginAsync(address, name, ct))
            {
                return Results.Json(new { error = "Too many wrong passwords: try again later." }, statusCode: StatusCodes.Status429TooManyRequests);
            }

            var result = await users.LoginAsync(name, request.Password ?? string.Empty, ct);
            await throttle.DoneAsync(address, name, result.Succeeded, ct);
            if (!result.Succeeded)
            {
                return Results.Unauthorized();
            }

            // Everybody knows the default password: it is only good on the machine of the server.
            if (request.Password == LocalUserService.DefaultPassword && http.Connection.RemoteIpAddress is { } remote && !IPAddress.IsLoopback(remote))
            {
                return Results.Json(new { error = "The default password can only be used from the server itself." }, statusCode: StatusCodes.Status403Forbidden);
            }

            var token = await sessions.CreateAsync(result.User!, result.Role, ct);
            return Results.Ok(new { token, role = result.Role.ToString(), mustChangePassword = result.MustChangePassword });
        });

        app.MapPost(prefix + "/auth/password", async ([FromServices] LocalUserService users, [FromServices] SessionStore sessions, HttpRequest http, ChangePasswordRequest request, CancellationToken ct) =>
        {
            if (await sessions.ValidateAsync(BearerToken(http), ct) is not { } session)
            {
                return Results.Unauthorized();
            }

            var error = await users.ChangePasswordAsync(session.User, request.CurrentPassword ?? string.Empty, request.NewPassword ?? string.Empty, ct);
            return error is null ? Results.NoContent() : Results.BadRequest(new { error });
        });

        app.MapPost(prefix + "/auth/logout", async ([FromServices] SessionStore sessions, HttpRequest http, CancellationToken ct) =>
        {
            await sessions.RevokeAsync(BearerToken(http), ct);
            return Results.NoContent();
        });

        return app;
    }

    public static string? BearerToken(HttpRequest request)
    {
        var header = request.Headers.Authorization.FirstOrDefault();
        return header is not null && header.StartsWith("Bearer ", StringComparison.Ordinal) ? header["Bearer ".Length..] : null;
    }

    public static bool TryBearer(HttpRequest request, SessionStore sessions, out SessionInfo session) =>
        sessions.TryValidate(BearerToken(request), out session);
}
