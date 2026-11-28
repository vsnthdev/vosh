use std::process::ExitCode;

use anyhow::Result;
use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};
use clor::ClorExt;

mod github;
mod login;
mod pulls;
mod review;
mod send;
mod tui;

/// A command line application.
#[derive(Debug, Parser)]
#[command(name = "vosh", version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Log in to a service.
    Login(login::LoginArgs),
    /// Pick open GitHub pull requests and send review requests to WhatsApp.
    Send,
    /// Review pull requests posted in the WhatsApp tech group.
    Review,
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("\nerror: {error:#}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<()> {
    // `clor_style` installs a custom help template, so it must be applied to the
    // fully built command before parsing instead of using `Cli::parse()`.
    let matches = Cli::command().clor_style().get_matches();
    let cli = Cli::from_arg_matches(&matches).unwrap_or_else(|error| error.exit());

    match cli.command {
        Command::Login(args) => login::run(args),
        Command::Send => send::run(),
        Command::Review => review::run(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_login_github_subcommand() {
        let cli = Cli::try_parse_from(["vosh", "login", "github"])
            .expect("the login github subcommand should parse");

        match cli.command {
            Command::Login(args) => assert!(matches!(args.provider, login::LoginProvider::Github)),
            _ => panic!("expected the login subcommand"),
        }
    }

    #[test]
    fn parses_login_whatsapp_subcommand() {
        let cli = Cli::try_parse_from(["vosh", "login", "whatsapp"])
            .expect("the login whatsapp subcommand should parse");

        match cli.command {
            Command::Login(args) => {
                assert!(matches!(args.provider, login::LoginProvider::Whatsapp))
            }
            _ => panic!("expected the login subcommand"),
        }
    }

    #[test]
    fn login_requires_a_provider_subcommand() {
        let error = Cli::try_parse_from(["vosh", "login"]).unwrap_err();
        assert_eq!(
            error.kind(),
            clap::error::ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
        );
    }

    #[test]
    fn parses_send_subcommand() {
        let cli = Cli::try_parse_from(["vosh", "send"]).expect("the send subcommand should parse");

        assert!(matches!(cli.command, Command::Send));
    }

    #[test]
    fn parses_review_subcommand() {
        let cli =
            Cli::try_parse_from(["vosh", "review"]).expect("the review subcommand should parse");

        assert!(matches!(cli.command, Command::Review));
    }

    #[test]
    fn bare_invocation_requires_a_subcommand() {
        let error = Cli::try_parse_from(["vosh"]).unwrap_err();
        assert_eq!(
            error.kind(),
            clap::error::ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
        );
    }
}
