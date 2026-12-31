using Macbeth.Core.Security;
using Macbeth.Orchestra.Auth;
using Microsoft.AspNetCore.Http;

namespace Macbeth.Orchestra;

/// <summary>
/// The one authorization rule for every MACBETH HTTP API group: an API key or a login session is required.
/// Readers may GET; anything else needs the Admin role. A session whose password must still be changed gets 423.
/// </summary>
public static class MacbethAuthFilter
{
    public static async ValueTask<object?> AuthorizeAsync(Microsoft.AspNetCore.Http.EndpointFilterInvocationContext context, Microsoft.AspNetCore.Http.EndpointFilterDelegate next)
    {
            var services = context.HttpContext.RequestServices;
            var keys = services.GetRequiredService<ApiKeyStore>();
            var request = context.HttpContext.Request;
            if (!keys.TryValidate(request.Headers["X-Api-Key"].FirstOrDefault(), out var role))
            {
                // Otherwise accept a UI login session (Authorization: Bearer ...).
                var sessions = services.GetService<SessionStore>();
                var session = sessions is null ? null : await sessions.ValidateAsync(MacbethAuthEndpoints.BearerToken(request), context.HttpContext.RequestAborted);
                if (session is null)
                {
                    return Results.Unauthorized();
                }

                var users = services.GetService<Macbeth.Orchestra.Auth.LocalUserService>();
                role = session.Role;
                if (users is not null)
                {
                    // As the account is now: removed, its sessions are over; its role is the one it has today.
                    if (await users.FindAsync(session.User, context.HttpContext.RequestAborted) is not { } account)
                    {
                        return Results.Unauthorized();
                    }

                    if (account.MustChangePassword)
                    {
                        return Results.Problem(detail: "The default password must be changed before using the API.", statusCode: 423);
                    }

                    role = account.Role;
                }
            }

            var readOnly = HttpMethods.IsGet(context.HttpContext.Request.Method) || HttpMethods.IsHead(context.HttpContext.Request.Method);
            if (!readOnly && role != ApiRole.Admin)
            {
                return Results.StatusCode(StatusCodes.Status403Forbidden);
            }

            return await next(context);
    }
}
