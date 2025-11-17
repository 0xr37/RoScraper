import json
import requests
import threading
import time
from requests.exceptions import ProxyError, RequestException
from queue import LifoQueue, Empty
from threading import Lock

lock = Lock()

def logging(line: str):
    global lock
    with lock:
        with open('output\\logging.txt', 'a') as file:
            file.write(f'{line}\n')

def writetofile(line: str):
    global lock
    with lock:
        with open('output\\output.jsonl', 'a') as f:
            f.write(json.dumps(line) + '\n')

def getResoponse(id: str, proxy: str, item, workerNum):
    url = f'https://api.rolimons.com/players/v1/playerassets/{id}'

    headers = {
        "User-Agent": "Mozilla/5.0",
        "DNT": "1",
    }

    proxies = {
        "http": f"http://{proxy}",
        "https": f"http://{proxy}"
    }

    response = requests.get(url=url, headers=headers, proxies=proxies)

    data: dict = response.json()
    success = data.get('success')

    if success:
        return data, response.headers, response.status_code
    else:
        code = data.get('code')
        if code == 15:
            return None
        else:
            error = f'getResponse: getResponse no success line: {item} | {workerNum} | {response.status_code} | {response.text} | {response.headers}'
            logging(error)
            return data, response.headers, response.status_code

def sortData(data: dict):
    assets = data.get('playerAssets', {})
    privacy = data.get('playerPrivacyEnabled')
    terminated = data.get('playerTerminated')
    verified = data.get('playerVerified')

    return assets, privacy, terminated, verified,

def getData(item: str, stack: LifoQueue, workerNum: str, proxy: str, id: str):
    try:
        data, headers, statusCode = getResoponse(id=id, proxy=proxy, item=item, workerNum=workerNum)
        return data, headers, statusCode
    except TypeError:
        error = f'getData: getResponse TypeError (probably returned none) line: {item} | {workerNum} | '
        logging(error)
        time.sleep(5)
        return False
    except ProxyError:
        stack.put(item)

        error = f'getData: ProxyError on {item}, put | Worker: {workerNum}'

        logging(error)
        logging(f'stack: pushing {item} | Worker: {workerNum}')
        time.sleep(10)

        return False
    except RequestException as e:
        stack.put(item)

        error = f'getData: RequestException {e} on {item}, put | Worker: {workerNum}'

        logging(error)
        logging(f'stack: pushing {item} | Worker: {workerNum}')
        time.sleep(20)

        return False

def createStack():
    stack = LifoQueue()
    tempList = list()
    with open('input\\input.txt') as file:
        for line in file:
            line = line.strip().split(', ')
            tempList.append(line)
    
    for x in reversed(tempList):
        stack.put(x)
    
    return stack

def reformatLine(line, assets, private, terminated, verified):

    username = line[0]
    userID = line[1]


    reformatedLine = {
                    userID: {
                    "username": username,
                    "id": int(userID),
                    "private": private,
                    "terminated": terminated,
                    "verified": verified,
                    "playerAssets": assets
                    }
    }

    return reformatedLine


def worker(stack: LifoQueue, workerNum: str, proxy: str):
    while True:
        try:
            item = stack.get()
        except Empty:
            break

        if item is None:
            stack.task_done()
            break

        logging(f'worker: Trying {item} | Worker: {workerNum}')

        userID = item[1]
        try:
            data, headers, statusCode = getData(item, stack, workerNum, proxy, userID)
        except TypeError:
            continue

        if statusCode == 200:
            assets, private, terminated, verified = sortData(data)
            newLine = reformatLine(item, assets, private, terminated, verified)
            writetofile(newLine)
            logging(f'worker: Succeded in {item}, Sleeping for 20 seconds | Worker: {workerNum}')
            time.sleep(20)
        elif statusCode == 429:
            logging(f'worker: Error code 429 | Worker: {workerNum} | Line: {item}')
            stack.put(item)
            timetosleep = int(headers.get('Retry-After') if headers.get('Retry-After') else 120)
            logging(f'worker: Sleeping for {timetosleep} | Worker: {workerNum} | Line: {item}')
            time.sleep(timetosleep)
        else:
            logging(f'worker: Something went wrong on this line, sleeping for 60s | Worker: {workerNum} | Line: {item} | Headers: {headers}')
            time.sleep(60)



def main():

    proxies = []
    with open('input\\proxies.txt', 'r') as file:
        for line in file:
            line = line.strip()
            if line:
                proxies.append(line)

    num = len(proxies)
    stack = createStack()

    threads = []
    for i in range(num):
        t = threading.Thread(target=worker, args=(stack, str(i+1), proxies[i]))
        threads.append(t)
        t.start()
    
    stack.join()

    for t in threads:
        t.join()


if __name__ == '__main__':
    main()
