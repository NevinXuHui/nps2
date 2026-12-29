#!/usr/bin/env python3
# Integration checks use temporary packages and a stub NPC; no host services are changed.
import tempfile,pathlib,tarfile,hashlib,http.server,functools,threading,json,urllib.parse,subprocess,os,socket
source=(pathlib.Path(__file__).resolve().parent.parent / 'install-npc.sh').read_bytes()
with tempfile.TemporaryDirectory(prefix='npc-auto-install-test-') as tmp:
 root=pathlib.Path(tmp);stage=root/'package';(stage/'conf').mkdir(parents=True)
 (stage/'npc').write_text('#!/bin/sh\ncase "$1" in -version) echo test-version ;; install|start) printf "%s\\n" "$@" >> "$NPC_TEST_ACTIONS" ;; *) exit 1 ;; esac\n');(stage/'npc').chmod(0o755)
 for name in ['npc.conf','multi_account.conf']:(stage/'conf'/name).write_text('default\n')
 archive=root/'linux_arm64_client.tar.gz'
 with tarfile.open(archive,'w:gz') as t:
  for name in ['npc','conf/npc.conf','conf/multi_account.conf']:t.add(stage/name,arcname=name)
 (root/(archive.name+'.sha256')).write_text(hashlib.sha256(archive.read_bytes()).hexdigest()+'  '+archive.name+'\n')
 calls=[]
 class Handler(http.server.SimpleHTTPRequestHandler):
  def log_message(self,*a):pass
  def do_POST(self):
   if self.headers.get('Authorization')!='Bearer installation-test-token':self.send_error(401);return
   d=urllib.parse.parse_qs(self.rfile.read(int(self.headers['Content-Length'])).decode());calls.append(d)
   assert d['hostname']==[socket.gethostname()]
   b=json.dumps({'status':1,'client_id':123,'vkey':'a'*32,'server':'118.31.36.236:8024','type':'tcp','ssh_port':19422,'ssh_host':'118.31.36.236'}).encode()
   self.send_response(200);self.send_header('Content-Length',str(len(b)));self.end_headers();self.wfile.write(b)
 srv=http.server.ThreadingHTTPServer(('127.0.0.1',0),functools.partial(Handler,directory=str(root)))
 threading.Thread(target=srv.serve_forever,daemon=True).start();url=f'http://127.0.0.1:{srv.server_port}'
 args=['sh','-s','--','--arch','arm64','--download-base',url,'--enroll-url',url+'/enroll/client','--bin-dir',str(root/'bin'),'--config-dir',str(root/'conf')]
 env=os.environ.copy();env['NPC_TEST_ACTIONS']=str(root/'actions')
 def run(extra=(),ok=True):
  p=subprocess.run(args+list(extra),input=source,env=env,capture_output=True,timeout=30)
  assert (p.returncode==0)==ok,p.stdout.decode()+p.stderr.decode()
  return p
 run(ok=False);assert not (root/'bin').exists()
 print('PASS: missing authorization fails before installation')
 p=run(['--enroll-token','installation-test-token'])
 assert b'a'*32 not in p.stdout and b'installation-test-token' not in p.stdout
 assert b'ssh -p 19422' in p.stdout and b'127.0.0.1:22' in p.stdout
 assert '-vkey='+'a'*32 in (root/'actions').read_text()
 assert 'start' in (root/'actions').read_text()
 device=(root/'conf/npc-device.id').read_text()
 (root/'conf/npc.conf').write_text('custom\n')
 run(['--enroll-token','installation-test-token'])
 assert calls[0]['device_id']==calls[1]['device_id']==[device]
 assert (root/'conf/npc.conf').read_text()=='custom\n'
 print('PASS: piped installer creates client with hostname, consumes vkey and registers/starts stub service')
 print('PASS: repeated installation reuses device ID and preserves existing configuration')
 count=len(calls);(root/'actions').unlink()
 run(['--install-only']);assert len(calls)==count and not (root/'actions').exists()
 print('PASS: install-only mode skips registration and service control')
 run(['--server','example.test:8024','--vkey','existing-key'])
 assert len(calls)==count and '-vkey=existing-key' in (root/'actions').read_text()
 print('PASS: existing vkey mode bypasses automatic enrollment')
 srv.shutdown()
