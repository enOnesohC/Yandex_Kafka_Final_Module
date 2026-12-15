from ShopAPI import ProducerObj


shopAPI = ProducerObj("products")
shopAPI.init_shema()

with open('data.txt', 'r', encoding='utf-8') as f:
    data = f.read()

messages = data.split(";")

for message in messages:
    shopAPI.send_message_no_schema(message)
