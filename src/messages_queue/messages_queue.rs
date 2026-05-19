use crate::messages::Message;

pub trait MessagesQueue {
    fn push(&mut self, message: Message);
    fn pop(&mut self) -> Option<Message>;
    fn is_empty(&self) -> bool;
}
