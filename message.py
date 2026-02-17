from confluent_kafka.serialization import Serializer, Deserializer


class Message:
    def __init__(self, receiver: str, text: str):
        self.receiver = receiver
        self.text = text


class MessageSerializer(Serializer):
    def __call__(self, obj: Message, ctx=None):
        receiver_bytes = obj.receiver.encode('utf-8')
        text_bytes = obj.text.encode('utf-8')

        result = len(receiver_bytes).to_bytes(4, byteorder='big')
        result += receiver_bytes
        result += len(text_bytes).to_bytes(4, byteorder='big')
        result += text_bytes

        return result


class MessageDeserializer(Deserializer):
    def __call__(self, value: bytes, ctx=None):
        if value is None:
            return None

        receiver_size = int.from_bytes(value[0:4], byteorder='big')
        receiver_bytes = value[4:4 + receiver_size]

        offset = 4 + receiver_size
        text_size = int.from_bytes(value[offset:offset + 4], byteorder='big')

        offset = offset + 4
        text_bytes = value[offset:offset + text_size]

        return Message(receiver_bytes.decode('utf-8'), text_bytes.decode('utf-8'))
