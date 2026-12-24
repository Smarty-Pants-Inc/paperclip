#!/usr/bin/env python3
"""loadorder.py CLONE BASE HEAD : values that are read while a file loads (const X = IMPORTED..., extends IMPORTED) although the file
they come from has not been loaded yet, for each file taken as the first one that a test or the server opens. Prints what HEAD adds."""
import subprocess, sys, re, posixpath as P, collections, threading
clone, base, head = sys.argv[1:4]
def g(*a): return subprocess.run(["git","-C",clone,*a],capture_output=True,text=True).stdout
IMP=re.compile(r'^(import|export)[ \t]+(type\s+)?((?:\{[^}]*\}|\*|[\w$]+)(?:\s*,\s*\{[^}]*\})?(?:\s+as\s+[\w$]+)?)\s*from\s*["\'](\.[^"\']+)["\']|^import\s*["\'](\.[^"\']+)["\']',re.M)
TOP=re.compile(r'^(?:export\s+)?(?:const|let|class)\s+([\w$]+)(.*?)(?=^\S(?<![)\]}]))',re.M|re.S)
LAZY=re.compile(r'^[^=]*=\s*(?:async\s*)?(?:function\b|<[^>]*>\s*\(|\([^;{]*?\)\s*(?::[^=]+?)?=>|[\w$]+\s*=>)',re.S)
def names(clause):
    out=[]
    m=re.search(r'\{([^}]*)\}',clause)
    if m:
        for x in m.group(1).split(","):
            x=x.strip()
            if x and not x.startswith("type "): out.append(re.split(r"\s+as\s+",x)[-1].strip())
    d=re.match(r'\s*([\w$]+)\s*(?:,|$)',clause)
    if d: out.append(d.group(1))
    s=re.search(r'\*\s+as\s+([\w$]+)',clause)
    if s: out.append(s.group(1))
    return out
def read(ref):
    files=[f for f in g("ls-tree","-r","--name-only",ref,"server/src").split("\n") if re.search(r"\.tsx?$",f) and ".test." not in f and "__tests__" not in f]
    have=set(files); E={}; eager=collections.defaultdict(dict)
    p=subprocess.Popen(["git","-C",clone,"cat-file","--batch"],stdin=subprocess.PIPE,stdout=subprocess.PIPE)
    threading.Thread(target=lambda:([p.stdin.write(f"{ref}:{f}\n".encode()) for f in files],p.stdin.close())).start()
    for f in files:
        h=p.stdout.readline().split()
        body=p.stdout.read(int(h[2])).decode("utf8","replace"); p.stdout.read(1)
        order=[]; src={}
        for m in IMP.finditer(body):
            spec=m.group(4) or m.group(5)
            if m.group(2): continue
            if m.group(3) and m.group(3).lstrip().startswith("{") and not names(m.group(3)) : continue
            t=re.sub(r"\.js$","",P.normpath(P.join(P.dirname(f),spec)))
            for c in (t+".ts",t+".tsx",t+"/index.ts",t):
                if c in have:
                    order.append(c)
                    if m.group(1)=="import" and m.group(3):
                        for n in names(m.group(3)): src[n]=c
                    break
        E[f]=list(dict.fromkeys(order))
        code=IMP.sub("",body)+"\nX"
        code=re.sub(r'/\*.*?\*/','',code,flags=re.S); code=re.sub(r'(?m)^\s*//.*$','',code)
        for m in TOP.finditer(code):
            text=m.group(0)
            if LAZY.match(text): continue
            cut=re.split(r'=>|\bfunction\b|\{\s*\n\s*(?:async\s+)?[\w$]+\(',text)[0]
            for n in set(re.findall(r'(?<![\w$.])[A-Za-z_$][\w$]*',cut)):
                if n in src and n!=m.group(1): eager[f].setdefault(src[n],set()).add(f"{m.group(1)} reads {n}")
    return E,eager
def bad(E,eager):
    out=collections.defaultdict(set); sys.setrecursionlimit(20000)
    for entry in E:
        num={}; done={}; n=0; k=0; st=[(entry,0)]; num[entry]=0; n=1
        while st:
            f,i=st.pop()
            if i<len(E[f]):
                st.append((f,i+1)); c=E[f][i]
                if c not in num: num[c]=n; n+=1; st.append((c,0))
            else: done[f]=k; k+=1
        for a,bs in eager.items():
            if a in done:
                for b in bs:
                    if done.get(b,1e9)>done[a] and b!=a:
                        for w in bs[b]: out[(a,b,w)].add(entry)
    return out
EB,GB=read(base); EH,GH=read(head); B,H=bad(EB,GB),bad(EH,GH)
s=lambda f:f.replace("server/src/",""); n=0
for k,v in sorted(H.items(),key=lambda x:-len(x[1]-B.get(x[0],set()))):
    new=v-B.get(k,set())
    if new:
        n+=1
        if n<=14: print(f"{s(k[0])}: {k[2]} from {s(k[1])}: empty when one of {len(new)} files is opened first (base {len(B.get(k,()))}), e.g. {', '.join(sorted(s(x) for x in new)[:3])}")
print(n,"values more than on the base can be read before they exist")
