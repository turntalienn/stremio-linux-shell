use serde::Deserialize;
use serde_json::Value;

use crate::downloads::{Download, DownloadRequest};

use super::request::IpcMessageRequest;

#[derive(Deserialize, Debug)]
pub enum IpcEventMpv {
    Observe(String),
    Command((String, Vec<String>)),
    Set((String, Value)),
    Change((String, Value)),
    Ended((String, Option<String>)),
}

#[derive(Deserialize, Debug)]
pub enum IpcEventDiscord {
    Status(bool),
    Connect,
    Disconnect,
    SetActivity((String, String, Option<String>)),
    ClearActivity,
}

#[derive(Deserialize, Debug)]
pub enum IpcEvent {
    Init,
    Ready,
    Quit,
    Fullscreen(bool),
    Visibility(bool),
    OpenMedia(String),
    Mpv(IpcEventMpv),
    MediaMetadata((String, Option<String>, Option<String>)),
    MediaStatus(bool),
    Discord(IpcEventDiscord),
    Downloads(IpcEventDownloads),
}

#[derive(Deserialize, Debug)]
pub enum IpcEventDownloads {
    List,
    Start(DownloadRequest),
    Pause(String),
    Resume(String),
    Remove(String),
    Changed(Vec<Download>),
}

impl TryFrom<&str> for IpcEvent {
    type Error = String;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        serde_json::from_str::<IpcMessageRequest>(value)
            .map_err(|e| format!("Failed to convert String to IpcEvent: {e}"))?
            .try_into()
            .map_err(|e| format!("Failed to convert IpcEvent to IpcMessageRequest: {e}"))
    }
}
