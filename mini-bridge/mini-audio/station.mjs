import {readFileSync} from 'node:fs';
import {homedir} from 'node:os';
import {station as usbStation} from './adb.mjs';
import {wifiStation} from './wifi.mjs';

export async function station(signal,config) {
  if(!config) {
    try{config=JSON.parse(readFileSync(homedir()+'/Library/Application Support/Yandex Mini Install/wifi/connection.json','utf8'));}
    catch(error){if(error.code==='ENOENT')return usbStation(signal);throw error;}
  }
  // A lost Wi-Fi connection never silently selects a different transport.
  return wifiStation(config,signal);
}
