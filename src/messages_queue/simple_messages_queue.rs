use std::collections::VecDeque;
use crate::messages::Message;
use super::messages_queue::MessagesQueue;

pub struct SimpleMessagesQueue {
    messages: VecDeque<Message>,
}

impl SimpleMessagesQueue {
    pub fn new() -> Self {
        Self {
            messages: VecDeque::new(),
        }
    }
}

impl MessagesQueue for SimpleMessagesQueue {
    fn push(&mut self, message: Message) {
        self.messages.push_back(message);
    }

    fn pop(&mut self) -> Option<Message> {
        self.messages.pop_front()
    }

    fn is_empty(&self) -> bool {
        self.messages.is_empty()
    }
}
