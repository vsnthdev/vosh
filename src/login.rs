// dispatches `vosh login <provider>` to the corresponding authentication flow.

use anyhow::Result;
use clap::{Args, Subcommand};

pub mod github;
pub mod whatsapp;

#[derive(Debug, Args)]
pub struct LoginArgs {
    #[command(subcommand)]
    pub provider: LoginProvider,
}

#[derive(Debug, Subcommand)]
pub enum LoginProvider {
    /// Log in to GitHub with a device code.
    Github,
    /// Log in to WhatsApp by scanning a QR code.
    Whatsapp,
}

pub fn run(args: LoginArgs) -> Result<()> {
    match args.provider {
        LoginProvider::Github => github::run(),
        LoginProvider::Whatsapp => whatsapp::run(),
    }
}
