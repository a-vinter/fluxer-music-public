//! Allocation-free command parsing shared by the gateway router and benchmarks.
/// A borrowed command; parsing does not allocate or access external services.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command<'a> {
    Play(&'a str),
    Join,
    Leave,
    Skip,
    Pause,
    Resume,
    Stop,
    Queue,
    Shuffle,
    Loop(&'a str),
    Volume(&'a str),
    NowPlaying,
    Cache,
    Ping,
    Help,
}
/// Parse a prefixed message, borrowing the argument from its original text.
pub fn parse<'a>(content: &'a str, prefix: &str) -> Option<Command<'a>> {
    let input = content.trim().strip_prefix(prefix)?;
    let (name, arg) = input.split_once(char::is_whitespace).unwrap_or((input, ""));
    let arg = arg.trim();
    Some(match name {
        "play" => Command::Play(arg),
        "join" => Command::Join,
        "leave" => Command::Leave,
        "skip" => Command::Skip,
        "pause" => Command::Pause,
        "resume" => Command::Resume,
        "stop" => Command::Stop,
        "queue" => Command::Queue,
        "shuffle" => Command::Shuffle,
        "loop" => Command::Loop(arg),
        "volume" => Command::Volume(arg),
        "nowplaying" | "np" => Command::NowPlaying,
        "cache" => Command::Cache,
        "ping" => Command::Ping,
        "help" => Command::Help,
        _ => return None,
    })
}
/// User-facing command reference; the router substitutes a configured prefix.
pub const HELP: &str = "`!play <url or title>` · `!play sc:<title>`\n`!join` · `!leave` · `!pause` · `!resume` · `!skip` · `!stop`\n`!queue` · `!shuffle` · `!loop off|track|queue` · `!volume 0..200`\n`!nowplaying` · `!cache` · `!ping`";
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parses_without_losing_unicode_or_url() {
        assert_eq!(
            parse("!play  Музыка для учёбы ", "!"),
            Some(Command::Play("Музыка для учёбы"))
        );
        assert_eq!(parse("!!play hi", "!"), None);
        assert_eq!(
            parse("!play https://soundcloud.com/a/b", "!"),
            Some(Command::Play("https://soundcloud.com/a/b"))
        );
        assert_eq!(parse("!playlist x", "!"), None);
    }
}
