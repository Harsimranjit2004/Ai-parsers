import pyautogui
import time

time.sleep(5)  # wait 5s so you can click on WhatsApp chat box

for i in range(10):  # change 10 to how many times you want
    pyautogui.typewrite("hello")
    pyautogui.press("enter")
    time.sleep(1)  # wait 1 second
