# set AIRFLOW__CORE__FERNET_KEY="yLrAsgAF_qprXQ6H9qxwzBZ6heVkIvJH18J3QU4Y-Dw="

from cryptography.fernet import Fernet  

fernet_key = Fernet.generate_key() 
print(fernet_key.decode())