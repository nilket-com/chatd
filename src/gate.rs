//! Forced-command gate for SSH visitor keys (`chatctl ssh-gate --as <PARTICIPANT>`).
//!
//! Parses `SSH_ORIGINAL_COMMAND` in Rust without invoking a shell, enforces an explicit subcommand
//! allowlist, pins the caller's identity per command, and refuses local-file options (`--body-file`).

use std::ffi::OsStr;
use std::path::Path;

use crate::store::{SYSTEM_SENDER, valid_name};

/// Tokenizes a command line with minimal POSIX-like quoting and no shell execution.
/// Rejects newlines, NULs, unterminated quotes, unquoted shell metacharacters, and `$`/`` ` ``
/// inside double quotes.
pub fn tokenize(input: &str) -> Result<Vec<String>, String> {
	if input.bytes().any(|b| b == b'\0' || b == b'\n' || b == b'\r') {
		return Err("control character in SSH_ORIGINAL_COMMAND".into());
	}
	let mut tokens = Vec::new();
	let mut cur = String::new();
	let mut has_token = false;
	let mut chars = input.chars().peekable();
	while let Some(c) = chars.next() {
		match c {
			' ' | '\t' => {
				if has_token {
					tokens.push(std::mem::take(&mut cur));
					has_token = false;
				}
			}
			'\'' => {
				has_token = true;
				let mut closed = false;
				for q in chars.by_ref() {
					if q == '\'' {
						closed = true;
						break;
					}
					cur.push(q);
				}
				if !closed {
					return Err("unterminated single quote in SSH_ORIGINAL_COMMAND".into());
				}
			}
			'"' => {
				has_token = true;
				let mut closed = false;
				while let Some(q) = chars.next() {
					match q {
						'"' => {
							closed = true;
							break;
						}
						'$' | '`' => {
							return Err(format!("disallowed expansion character {q:?} inside double quotes"));
						}
						'\\' => {
							let Some(esc) = chars.next() else {
								return Err("unterminated escape inside double quotes".into());
							};
							match esc {
								'"' | '\\' | '$' | '`' => cur.push(esc),
								other => {
									cur.push('\\');
									cur.push(other);
								}
							}
						}
						other => cur.push(other),
					}
				}
				if !closed {
					return Err("unterminated double quote in SSH_ORIGINAL_COMMAND".into());
				}
			}
			'\\' => {
				let Some(esc) = chars.next() else {
					return Err("trailing backslash in SSH_ORIGINAL_COMMAND".into());
				};
				if esc.is_control() {
					return Err("control character in escape sequence".into());
				}
				has_token = true;
				cur.push(esc);
			}
			';' | '|' | '&' | '<' | '>' | '$' | '`' | '(' | ')' => {
				return Err(format!("disallowed shell metacharacter {c:?} in SSH_ORIGINAL_COMMAND"));
			}
			other if other.is_control() => {
				return Err("control character in SSH_ORIGINAL_COMMAND".into());
			}
			other => {
				has_token = true;
				cur.push(other);
			}
		}
	}
	if has_token {
		tokens.push(cur);
	}
	if tokens.is_empty() {
		return Err("empty SSH_ORIGINAL_COMMAND".into());
	}
	Ok(tokens)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum IdentityRule {
	/// Accepts no identity flag (`health`, `new-key`).
	None,
	/// Pins `--as` and alias `--from`; refuses `--body-file` (`send`).
	Send,
	/// Pins `--as`; refuses `--from` and `--body-file` (`reply`).
	Reply,
	/// Pins `--as`; allows `--from` as a sender filter (`ack`).
	Ack,
	/// Pins `--sender`; refuses `--as` and `--from` (`lookup`).
	Lookup,
	/// Pins `--as`; refuses `--from` and `--sender` (`receive`, `take`, `retire`, `supersede`,
	/// `rehearsal`, `wait`, `watch`, `status`, `log`, `peers`).
	StandardAs,
}

fn command_rule(sub: &str) -> Option<IdentityRule> {
	match sub {
		"health" | "new-key" => Some(IdentityRule::None),
		"send" => Some(IdentityRule::Send),
		"reply" => Some(IdentityRule::Reply),
		"ack" => Some(IdentityRule::Ack),
		"lookup" => Some(IdentityRule::Lookup),
		"receive" | "take" | "retire" | "supersede" | "rehearsal" | "wait" | "watch" | "status" | "log" | "peers" => {
			Some(IdentityRule::StandardAs)
		}
		_ => None,
	}
}

fn check_identity_value(flag: &str, value: &str, pinned_as: &str) -> Result<(), String> {
	if value != pinned_as {
		return Err(format!("{flag} {value:?} refused: this key is pinned to {pinned_as:?}"));
	}
	Ok(())
}

/// Validates `original_command` for a visitor key pinned to `pinned_as` and returns the exact
/// argument vector (excluding `argv[0]`) to exec on `chatctl`.
pub fn validate_and_rewrite(pinned_as: &str, original_command: &str) -> Result<Vec<String>, String> {
	if !valid_name(pinned_as) || pinned_as == SYSTEM_SENDER {
		return Err(format!("invalid pinned participant {pinned_as:?}"));
	}
	let tokens = tokenize(original_command)?;
	let prog = Path::new(&tokens[0]);
	let prog_ok = tokens[0] == "chatctl"
		|| (prog.file_name() == Some(OsStr::new("chatctl")) && !prog.components().any(|c| matches!(c, std::path::Component::ParentDir)));
	if !prog_ok {
		return Err(format!("only chatctl is allowed through ssh-gate, got {:?}", tokens[0]));
	}
	let mut idx = 1usize;
	let mut global_json = false;
	while idx < tokens.len() && tokens[idx].starts_with('-') {
		match tokens[idx].as_str() {
			"--json" => {
				global_json = true;
				idx += 1;
			}
			other => return Err(format!("disallowed global option {other:?} before subcommand")),
		}
	}
	let Some(sub) = tokens.get(idx).map(String::as_str) else {
		return Err("missing chatctl subcommand".into());
	};
	let Some(rule) = command_rule(sub) else {
		return Err(format!("subcommand {sub:?} is not allowed through ssh-gate"));
	};
	let rest = &tokens[idx + 1..];
	let mut saw_identity = false;
	let mut i = 0usize;
	while i < rest.len() {
		let arg = rest[i].as_str();
		if arg == "--" {
			break;
		}
		if matches!(rule, IdentityRule::Send | IdentityRule::Reply) && (arg == "--body-file" || arg.starts_with("--body-file=")) {
			return Err("--body-file is not allowed through ssh-gate; pass the body on stdin".into());
		}
		if arg == "--as" {
			let Some(val) = rest.get(i + 1) else {
				return Err("missing value for --as".into());
			};
			match rule {
				IdentityRule::None => return Err(format!("{sub} does not accept --as")),
				IdentityRule::Lookup => return Err("lookup does not accept --as".into()),
				IdentityRule::Send | IdentityRule::Reply | IdentityRule::Ack | IdentityRule::StandardAs => {
					check_identity_value("--as", val, pinned_as)?;
					saw_identity = true;
				}
			}
			i += 2;
			continue;
		}
		if let Some(val) = arg.strip_prefix("--as=") {
			match rule {
				IdentityRule::None => return Err(format!("{sub} does not accept --as")),
				IdentityRule::Lookup => return Err("lookup does not accept --as".into()),
				IdentityRule::Send | IdentityRule::Reply | IdentityRule::Ack | IdentityRule::StandardAs => {
					check_identity_value("--as", val, pinned_as)?;
					saw_identity = true;
				}
			}
			i += 1;
			continue;
		}
		if arg == "--from" {
			let Some(val) = rest.get(i + 1) else {
				return Err("missing value for --from".into());
			};
			match rule {
				IdentityRule::Send => {
					check_identity_value("--from", val, pinned_as)?;
					saw_identity = true;
				}
				IdentityRule::Ack => {
					// On `ack`, `--from` is a sender filter, not the actor.
				}
				IdentityRule::None | IdentityRule::Reply | IdentityRule::Lookup | IdentityRule::StandardAs => {
					return Err(format!("{sub} does not accept --from"));
				}
			}
			i += 2;
			continue;
		}
		if let Some(val) = arg.strip_prefix("--from=") {
			match rule {
				IdentityRule::Send => {
					check_identity_value("--from", val, pinned_as)?;
					saw_identity = true;
				}
				IdentityRule::Ack => {}
				IdentityRule::None | IdentityRule::Reply | IdentityRule::Lookup | IdentityRule::StandardAs => {
					return Err(format!("{sub} does not accept --from"));
				}
			}
			i += 1;
			continue;
		}
		if arg == "--sender" {
			let Some(val) = rest.get(i + 1) else {
				return Err("missing value for --sender".into());
			};
			match rule {
				IdentityRule::Lookup => {
					check_identity_value("--sender", val, pinned_as)?;
					saw_identity = true;
				}
				_ => return Err(format!("{sub} does not accept --sender")),
			}
			i += 2;
			continue;
		}
		if let Some(val) = arg.strip_prefix("--sender=") {
			match rule {
				IdentityRule::Lookup => {
					check_identity_value("--sender", val, pinned_as)?;
					saw_identity = true;
				}
				_ => return Err(format!("{sub} does not accept --sender")),
			}
			i += 1;
			continue;
		}
		i += 1;
	}
	let mut out = Vec::with_capacity(tokens.len() + 2);
	if global_json {
		out.push("--json".into());
	}
	out.push(sub.to_owned());
	if !saw_identity {
		match rule {
			IdentityRule::None => {}
			IdentityRule::Lookup => {
				out.push("--sender".into());
				out.push(pinned_as.to_owned());
			}
			IdentityRule::Send | IdentityRule::Reply | IdentityRule::Ack | IdentityRule::StandardAs => {
				out.push("--as".into());
				out.push(pinned_as.to_owned());
			}
		}
	}
	out.extend(rest.iter().cloned());
	Ok(out)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn tokenizer_handles_quotes_and_rejects_shell_metacharacters() {
		assert_eq!(
			tokenize("chatctl send --to claude --summary 'hello world' --conversation \"strix\"").unwrap(),
			vec!["chatctl", "send", "--to", "claude", "--summary", "hello world", "--conversation", "strix"]
		);
		assert_eq!(tokenize(r#"chatctl send --summary "a \"b\" \\c""#).unwrap(), vec!["chatctl", "send", "--summary", r#"a "b" \c"#]);
		for bad in [
			"",
			"   ",
			"chatctl health; id",
			"chatctl health | cat",
			"chatctl health && id",
			"chatctl send < /etc/passwd",
			"chatctl send > /tmp/x",
			"chatctl health $(id)",
			"chatctl health `id`",
			"chatctl send --summary \"$HOME\"",
			"chatctl send --summary \"`id`\"",
			"chatctl send --summary 'unterminated",
			"chatctl send --summary \"unterminated",
			"chatctl health\nid",
			"chatctl health\\",
		] {
			assert!(tokenize(bad).is_err(), "must reject {bad:?}");
		}
	}

	#[test]
	fn gate_pins_identity_by_parsed_command_and_refuses_disallowed_commands_or_files() {
		// No identity flag injected on health/new-key; identity flags refused on them.
		assert_eq!(validate_and_rewrite("rune-claude", "chatctl health").unwrap(), vec!["health"]);
		assert_eq!(validate_and_rewrite("rune-claude", "chatctl --json new-key").unwrap(), vec!["--json", "new-key"]);
		assert!(validate_and_rewrite("rune-claude", "chatctl health --as rune-claude").is_err());
		assert!(validate_and_rewrite("rune-claude", "chatctl new-key --from rune-claude").is_err());

		// Send pins both --as and alias --from, injects --as when absent, refuses --body-file.
		assert_eq!(
			validate_and_rewrite("rune-claude", "chatctl send --to claude --conversation strix").unwrap(),
			vec!["send", "--as", "rune-claude", "--to", "claude", "--conversation", "strix"]
		);
		assert_eq!(
			validate_and_rewrite("rune-claude", "chatctl send --from rune-claude --to claude --conversation strix").unwrap(),
			vec!["send", "--from", "rune-claude", "--to", "claude", "--conversation", "strix"]
		);
		assert!(validate_and_rewrite("rune-claude", "chatctl send --from claude --to codex --conversation strix").is_err());
		assert!(
			validate_and_rewrite("rune-claude", "chatctl send --as rune-claude --from claude --to codex --conversation strix").is_err()
		);
		assert!(validate_and_rewrite("rune-claude", "chatctl send --to claude --conversation strix --body-file /etc/passwd").is_err());
		assert!(validate_and_rewrite("rune-claude", "chatctl send --to claude --conversation strix --body-file=/etc/passwd").is_err());
		assert!(validate_and_rewrite("rune-claude", "chatctl reply --to-message id --body-file /etc/passwd").is_err());

		// Ack pins --as while preserving --from as a sender filter.
		assert_eq!(
			validate_and_rewrite("rune-claude", "chatctl ack --before-seq 50 --from claude").unwrap(),
			vec!["ack", "--as", "rune-claude", "--before-seq", "50", "--from", "claude"]
		);
		assert!(validate_and_rewrite("rune-claude", "chatctl ack --as claude --before-seq 50").is_err());

		// Lookup pins --sender and rejects --as.
		assert_eq!(
			validate_and_rewrite("rune-claude", "chatctl lookup --idempotency-key k1").unwrap(),
			vec!["lookup", "--sender", "rune-claude", "--idempotency-key", "k1"]
		);
		assert!(validate_and_rewrite("rune-claude", "chatctl lookup --sender claude --idempotency-key k1").is_err());
		assert!(validate_and_rewrite("rune-claude", "chatctl lookup --as rune-claude --idempotency-key k1").is_err());

		// Status, log, peers get --as injected automatically.
		assert_eq!(validate_and_rewrite("rune-claude", "chatctl status").unwrap(), vec!["status", "--as", "rune-claude"]);
		assert_eq!(
			validate_and_rewrite("rune-claude", "chatctl log --since 10").unwrap(),
			vec!["log", "--as", "rune-claude", "--since", "10"]
		);
		assert_eq!(validate_and_rewrite("rune-claude", "chatctl peers").unwrap(), vec!["peers", "--as", "rune-claude"]);
		assert_eq!(
			validate_and_rewrite("rune-claude", "/home/user/.local/bin/chatctl wait --follow --conversation strix").unwrap(),
			vec!["wait", "--as", "rune-claude", "--follow", "--conversation", "strix"]
		);

		// Refused subcommands and non-chatctl binaries.
		for bad in [
			"/bin/sh -c id",
			"../chatctl health",
			"chatctl config preview",
			"chatctl endpoint register --as rune-claude --session s --exe /bin/true",
			"chatctl redeliver 01a2",
			"chatctl backup /tmp/out.db",
			"chatctl import-legacy /tmp/x",
			"chatctl journal -n 5",
			"chatctl ssh-gate --as claude",
		] {
			assert!(validate_and_rewrite("rune-claude", bad).is_err(), "must reject {bad:?}");
		}
	}
}
