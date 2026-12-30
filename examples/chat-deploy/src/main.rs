//! Where the chat app runs. Every environment can use another model, without a change to the app.

use rondine_deploy::{local, prelude::*};

fn main() {
    rondine_deploy::run(chat::app(), environments())
}

fn environments() -> Environments {
    let envs = Environments::new()
        .assets("examples/chat/web")
        .env("dev", Env::new().secret("MODEL_KEY").target(local::target()))
        .default_env("dev");

    // another model, for example one on this computer:
    // `CHAT_MODEL=openai:<model>@http://localhost:11434/v1 rondine start --deploy chat-deploy --env other`
    match std::env::var("CHAT_MODEL") {
        Ok(model) => envs.env("other", Env::new().var("MODEL_ASSISTANT", &model).secret("MODEL_KEY").target(local::target())),
        Err(_) => envs,
    }
}
