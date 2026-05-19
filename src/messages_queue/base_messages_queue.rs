use crate::messages::Message;
use super::messages_queue::MessagesQueue;

pub struct BaseMessagesQueue {
    pub messages: Vec<Message>,
}

impl BaseMessagesQueue {
    pub fn new() -> Self {
        Self {
            messages: Vec::new(),
        }
    }
}

impl MessagesQueue for BaseMessagesQueue {
    fn push(&mut self, message: Message) {
        self.messages.push(message);
    }

    fn pop(&mut self) -> Option<Message> {
        if self.messages.is_empty() {
            None
        } else {
            Some(self.messages.remove(0))
        }
    }

    fn is_empty(&self) -> bool {
        self.messages.is_empty()
    }
}
