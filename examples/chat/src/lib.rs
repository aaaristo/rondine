//! A chat with a language model. The answer appears in the browser while the model writes it.
//!
//! It has no sign-in: whoever can open it can use the model at your cost. Add one before you deploy it.

use rondine::prelude::*;
use rondine_models::prelude::*;

const ASSISTANT: Model = Model::new("assistant", "anthropic:claude-opus-5-6").key("MODEL_KEY");

/// How much of a long conversation the model sees.
const REMEMBERED: usize = 20;
const LONGEST_QUESTION: usize = 8_000;

pub fn app() -> App {
    App::new("chat").models([ASSISTANT]).tables(tables![Exchange]).endpoints(endpoints![ask, history])
}

/// A question and its answer. Only the text is kept, so that a conversation can be shortened, and
/// continued with another model.
#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "exchanges", partition_key = chat_id, sort_key = id)]
pub struct Exchange {
    pub chat_id: Ulid,
    pub id: Ulid,
    pub question: String,
    pub answer: String,
}

#[derive(Debug, Deserialize)]
pub struct Question {
    pub text: String,
}

async fn latest(ctx: &Ctx, chat_id: &Ulid) -> Result<Vec<Exchange>> {
    let page = ctx.table::<Exchange>().query(Exchange::partition(chat_id)).desc().limit(REMEMBERED).await?;
    let mut exchanges: Vec<Exchange> = page.items.into_iter().map(|d| d.into_inner()).collect();
    exchanges.reverse();
    Ok(exchanges)
}

/// The browser makes up the id of a new chat.
#[endpoint(GET "/api/chats/{chat_id}")]
pub async fn history(ctx: Ctx, Path(chat_id): Path<Ulid>) -> ApiResult<Json<Vec<Exchange>>> {
    Ok(Json(latest(&ctx, &chat_id).await?))
}

/// Sends the answer as events: `text` for each piece, and `done` once it is saved, or `failed`.
#[endpoint(POST "/api/chats/{chat_id}")]
pub async fn ask(ctx: Ctx, Path(chat_id): Path<Ulid>, Json(q): Json<Question>) -> ApiResult<Sse<impl Stream<Item = Result<Event>>>> {
    if q.text.trim().is_empty() || q.text.len() > LONGEST_QUESTION {
        return Err(Error::invalid("a question has between 1 and 8000 characters").into());
    }
    let before = latest(&ctx, &chat_id).await?;
    let pieces = ctx
        .model(ASSISTANT)
        .system("You are a friendly assistant. Answer briefly, in plain text without Markdown.")
        .turns(before.into_iter().flat_map(|e| [Turn::user(e.question), Turn::assistant(e.answer)]))
        .user(&q.text)
        .effort(Effort::Low)
        .max_tokens(4_000)
        .stream()
        .await?;

    let events = pieces.then(move |piece| {
        let (ctx, question) = (ctx.clone(), q.text.clone());
        async move {
            let sent = match piece {
                Ok(Piece::Text(text)) => Event::json(&text).map(|e| e.event("text")),
                Ok(Piece::Done(answer)) => save(&ctx, chat_id, question, answer).await,
                Ok(_) => Ok(Event::comment("")),
                Err(e) => Err(e),
            };
            // the response has started, so an error can only be told in an event
            sent.or_else(|e| {
                rondine::error!(ctx, "no answer", error = e.to_string());
                Ok(Event::data("").event("failed"))
            })
        }
    });
    Ok(Sse::new(events))
}

async fn save(ctx: &Ctx, chat_id: Ulid, question: String, answer: rondine_models::Answer) -> Result<Event> {
    let answer = answer.text()?;
    ctx.table::<Exchange>().put(&Exchange { chat_id, id: ctx.ulid(), question, answer }).await?;
    Ok(Event::data("").event("done"))
}
