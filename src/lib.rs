#[allow(warnings)]
mod bindings;
mod protocol;

use bindings::exports::theater::simple::actor::Guest;
use bindings::exports::theater::simple::message_server_client::Guest as MessageServerClient;
use bindings::exports::theater::simple::supervisor_handlers::Guest as SupervisorHandlers;
use bindings::theater::simple::message_server_host::{request, send};
use bindings::theater::simple::runtime::log;
use bindings::theater::simple::supervisor::spawn;
use bindings::theater::simple::types::{ChainEvent, ChannelAccept, WitActorError, WitErrorType};
//use genai_types::Message;
use bindings::colinrozzi::genai_types::types::Message;
use serde::{Deserialize, Serialize};
use serde_json::{Value, from_slice, to_vec};

struct Component;

// Protocol types for external communication
#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "type")]
enum ChatProxyRequest {
    GetChatStateActorId,
    AddMessage {
        message: Message,
    },
    GetHistory,

    #[serde(rename = "get_metadata")]
    GetMetadata,
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "type")]
enum ChatProxyResponse {
    ChatStateActorId {
        actor_id: String,
    },
    Success,
    Error {
        message: String,
    },
    History {
        messages: Vec<Value>,
    },

    #[serde(rename = "metadata")]
    Metadata {
        conversation_id: String,
        store_id: String,
    },
}

// State management
#[derive(Serialize, Deserialize, Debug)]
struct ChatProxyState {
    actor_id: String,
    chat_state_actor_id: Option<String>,
    original_config: Value,
}

impl ChatProxyState {
    fn new(actor_id: String, config: Value) -> Self {
        Self {
            actor_id,
            chat_state_actor_id: None,
            original_config: config,
        }
    }

    fn set_chat_state_actor_id(&mut self, chat_actor_id: String) {
        self.chat_state_actor_id = Some(chat_actor_id);
    }

    fn get_chat_state_actor_id(&self) -> Result<&String, String> {
        self.chat_state_actor_id
            .as_ref()
            .ok_or_else(|| "Chat state actor not initialized".to_string())
    }
}

impl Guest for Component {
    fn init(state: Option<Vec<u8>>, params: (String,)) -> Result<(Option<Vec<u8>>,), String> {
        log("Chat proxy actor initializing...");

        let (actor_id,) = params;
        log(&format!("Actor ID: {}", actor_id));
        log(&format!(
            "Initial state string: {:?}",
            String::from_utf8_lossy(&state.clone().unwrap_or_default())
        ));

        // Parse the initial state (chat config)
        let config = match state {
            Some(state_bytes) => match from_slice::<Value>(&state_bytes) {
                Ok(config) => {
                    log(&format!("Parsed config: {}", config));
                    config
                }
                Err(e) => {
                    let error_msg = format!("Failed to parse initial state: {}", e);
                    log(&error_msg);
                    return Err(error_msg);
                }
            },
            None => {
                let error_msg = "No initial state provided - chat config is required";
                log(error_msg);
                return Err(error_msg.to_string());
            }
        };

        // Create our state
        let mut proxy_state = ChatProxyState::new(actor_id, config.clone());

        // Spawn the chat-state actor
        match spawn_chat_state_actor(&config) {
            Ok(chat_actor_id) => {
                log(&format!("Chat state actor spawned: {}", chat_actor_id));
                proxy_state.set_chat_state_actor_id(chat_actor_id);
            }
            Err(e) => {
                let error_msg = format!("Failed to spawn chat state actor: {}", e);
                log(&error_msg);
                return Err(error_msg);
            }
        }

        // Serialize our state
        let state_bytes =
            to_vec(&proxy_state).map_err(|e| format!("Failed to serialize proxy state: {}", e))?;

        log("Chat proxy actor initialized successfully");
        Ok((Some(state_bytes),))
    }
}

impl SupervisorHandlers for Component {
    fn handle_child_error(
        _state: Option<Vec<u8>>,
        params: (String, WitActorError),
    ) -> Result<(Option<Vec<u8>>,), String> {
        let (child_id, error) = params;
        log(&format!("Child error from {}: {:?}", child_id, error));

        match error {
            WitActorError {
                error_type: WitErrorType::Internal,
                data,
            } => {
                log(&format!("Internal error in child {}: {:?}", child_id, data));
                let error_event: ChainEvent = match from_slice(&data.unwrap()) {
                    Ok(event) => event,
                    Err(e) => {
                        log(&format!("Failed to deserialize error event: {}", e));
                        return Err(format!("Failed to deserialize error event: {}", e));
                    }
                };

                let error_str = String::from_utf8_lossy(&error_event.data);
                Err(format!(
                    "Internal error in child {}: {}",
                    child_id, error_str
                ))
            }
            _ => {
                log(&format!(
                    "Unhandled error type in child {}: {:?}",
                    child_id, error
                ));
                Err(format!(
                    "Unhandled error type in child {}: {:?}",
                    child_id, error
                ))
            }
        }
    }

    fn handle_child_exit(
        state: Option<Vec<u8>>,
        params: (String, Option<Vec<u8>>),
    ) -> Result<(Option<Vec<u8>>,), String> {
        let (child_id, _exit_state) = params;
        log(&format!("Child exit: {}", child_id));
        Ok((state,))
    }

    fn handle_child_external_stop(
        state: Option<Vec<u8>>,
        params: (String,),
    ) -> Result<(Option<Vec<u8>>,), String> {
        let (child_id,) = params;
        log(&format!("Child external stop: {}", child_id));
        Ok((state,))
    }
}

impl MessageServerClient for Component {
    fn handle_send(
        state: Option<Vec<u8>>,
        params: (Vec<u8>,),
    ) -> Result<(Option<Vec<u8>>,), String> {
        log("Chat proxy handling send message");

        let request = params.0;

        log(&format!(
            "Send message data: {:?}",
            String::from_utf8_lossy(&request)
        ));

        // Deserialize our state
        let proxy_state: ChatProxyState = match state {
            Some(ref state_bytes) => match from_slice(&state_bytes) {
                Ok(state) => state,
                Err(e) => {
                    let error_msg = format!("Failed to deserialize proxy state: {}", e);
                    log(&error_msg);
                    return Err(error_msg);
                }
            },
            None => {
                let error_msg = "No state available";
                log(error_msg);
                return Err(error_msg.to_string());
            }
        };

        send(proxy_state.get_chat_state_actor_id()?, &request)
            .map_err(|e| format!("Failed to send message: {:?}", e))?;

        Ok((state,))
    }

    fn handle_request(
        state: Option<Vec<u8>>,
        params: (String, Vec<u8>),
    ) -> Result<(Option<Vec<u8>>, (Option<Vec<u8>>,)), String> {
        log("Chat proxy handling request message");
        log(&format!(
            "Request params: request_id={}, data={:?}",
            params.0,
            String::from_utf8_lossy(&params.1)
        ));

        let (_request_id, data) = params;

        // Deserialize our state
        let mut proxy_state: ChatProxyState = match state {
            Some(state_bytes) => match from_slice(&state_bytes) {
                Ok(state) => state,
                Err(e) => {
                    let error_msg = format!("Failed to deserialize proxy state: {}", e);
                    log(&error_msg);
                    let error_response = ChatProxyResponse::Error { message: error_msg };
                    let response_bytes = to_vec(&error_response)
                        .map_err(|e| format!("Failed to serialize error response: {}", e))?;
                    return Ok((None, (Some(response_bytes),)));
                }
            },
            None => {
                let error_msg = "No state available";
                log(error_msg);
                let error_response = ChatProxyResponse::Error {
                    message: error_msg.to_string(),
                };
                let response_bytes = to_vec(&error_response)
                    .map_err(|e| format!("Failed to serialize error response: {}", e))?;
                return Ok((None, (Some(response_bytes),)));
            }
        };

        // Parse the request
        let req: ChatProxyRequest = match from_slice(&data) {
            Ok(req) => {
                log(&format!("Parsed request: {:?}", req));
                req
            }
            Err(e) => {
                let error_msg = format!("Failed to parse request: {}", e);
                log(&error_msg);
                let error_response = ChatProxyResponse::Error { message: error_msg };
                let response_bytes = to_vec(&error_response)
                    .map_err(|e| format!("Failed to serialize error response: {}", e))?;
                return Ok((
                    Some(to_vec(&proxy_state).unwrap_or_default()),
                    (Some(response_bytes),),
                ));
            }
        };

        // Handle the request
        let response = match req {
            ChatProxyRequest::GetChatStateActorId => {
                match proxy_state.get_chat_state_actor_id() {
                    Ok(actor_id) => {
                        log(&format!("Returning chat state actor ID: {}", actor_id));
                        to_vec(&ChatProxyResponse::ChatStateActorId {
                            actor_id: actor_id.clone(),
                        })
                        .map_err(|e| {
                            format!("Failed to serialize chat state actor ID response: {}", e)
                        })?
                    }
                    Err(e) => {
                        log(&format!("Error getting chat state actor ID: {}", e));
                        // in the case of a json error, return an Err that is a string to match the
                        // request signature
                        to_vec(&ChatProxyResponse::Error { message: e })
                            .map_err(|e| format!("Failed to serialize error response: {}", e))?
                    }
                }
            }
            _ => match request(proxy_state.get_chat_state_actor_id()?, &data) {
                Ok(resp_data) => {
                    log(&format!(
                        "Received response from chat state actor: {:?}",
                        String::from_utf8_lossy(&resp_data)
                    ));
                    resp_data
                }
                Err(e) => {
                    let error_msg = format!("Failed to forward request: {:?}", e);
                    log(&error_msg);
                    to_vec(&ChatProxyResponse::Error { message: error_msg })
                        .map_err(|e| format!("Failed to serialize error response: {}", e))?
                }
            },
        };

        // Keep the same state (no changes needed)
        let current_state_bytes = to_vec(&proxy_state)
            .map_err(|e| format!("Failed to serialize current state: {}", e))?;

        Ok((Some(current_state_bytes), (Some(response),)))
    }

    fn handle_channel_open(
        state: Option<Vec<u8>>,
        _params: (String, Vec<u8>),
    ) -> Result<(Option<Vec<u8>>, (ChannelAccept,)), String> {
        log("Chat proxy: Channel open request");
        Ok((
            state,
            (ChannelAccept {
                accepted: true,
                message: None,
            },),
        ))
    }

    fn handle_channel_close(
        state: Option<Vec<u8>>,
        params: (String,),
    ) -> Result<(Option<Vec<u8>>,), String> {
        let (channel_id,) = params;
        log(&format!("Chat proxy: Channel closed: {}", channel_id));
        Ok((state,))
    }

    fn handle_channel_message(
        state: Option<Vec<u8>>,
        params: (String, Vec<u8>),
    ) -> Result<(Option<Vec<u8>>,), String> {
        let (channel_id, _message) = params;
        log(&format!(
            "Chat proxy: Received channel message on: {}",
            channel_id
        ));
        Ok((state,))
    }
}

// Helper functions
fn spawn_chat_state_actor(chat_config: &Value) -> Result<String, String> {
    log("Spawning chat-state actor...");

    let manifest_path = "/Users/colinrozzi/work/actor-registry/chat-state/manifest.toml";

    let initial_state_bytes = to_vec(&chat_config)
        .map_err(|e| format!("Failed to serialize chat-state config: {}", e))?;

    // Spawn the actor
    match spawn(manifest_path, Some(&initial_state_bytes)) {
        Ok(actor_id) => {
            log(&format!(
                "Successfully spawned chat-state actor: {}",
                actor_id
            ));
            Ok(actor_id)
        }
        Err(e) => {
            log(&format!("Failed to spawn chat-state actor: {:?}", e));
            Err(format!("Spawn failed: {:?}", e))
        }
    }
}

bindings::export!(Component with_types_in bindings);
