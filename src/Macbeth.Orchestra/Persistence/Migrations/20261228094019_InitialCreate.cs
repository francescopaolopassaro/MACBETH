using System;
using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace Macbeth.Orchestra.Persistence.Migrations
{
    /// <inheritdoc />
    public partial class InitialCreate : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            // Plain SQL so that it does not matter who made the table first: the Rust server creates the same one.
            migrationBuilder.Sql(
                """
                CREATE TABLE IF NOT EXISTS macbeth_secrets (
                    "Name" character varying(128) NOT NULL,
                    "Value" text NOT NULL,
                    "UpdatedAt" timestamp with time zone NOT NULL,
                    CONSTRAINT "PK_macbeth_secrets" PRIMARY KEY ("Name"));
                """);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropTable(
                name: "macbeth_secrets");
        }
    }
}
