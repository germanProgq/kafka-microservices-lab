export const css = `
*{box-sizing:border-box}
body{margin:0;font:16px/1.5 system-ui,-apple-system,"Segoe UI",sans-serif;color:#1d232a;background:#f4f5f2}
main{max-width:640px;margin:48px auto;padding:0 20px}
h1{font-size:26px;margin:0 0 4px}
p.sub{margin:0 0 28px;color:#5b6570}
nav{margin-bottom:28px;font-size:14px}
a{color:#0d6b58}
form{display:grid;gap:14px;background:#fff;border:1px solid #dfe2dc;border-radius:10px;padding:22px}
label{display:grid;gap:4px;font-size:14px;font-weight:600}
label small{font-weight:400;color:#5b6570}
input,select,button{font:inherit;padding:9px 11px;border:1px solid #c5cbc2;border-radius:7px;background:#fff}
input:focus,select:focus{outline:2px solid #0d6b58;outline-offset:1px}
button{background:#0d6b58;color:#fff;border:0;font-weight:600;cursor:pointer}
button:disabled{opacity:.6;cursor:default}
.row{display:grid;grid-template-columns:1fr 1fr;gap:14px}
.out{margin-top:18px;padding:14px 16px;border-radius:8px;background:#fff;border:1px solid #dfe2dc}
.out:empty{display:none}
.err{border-color:#d9a0a0;background:#fbefef;color:#8a1f1f}
.inline{display:flex;gap:8px;grid-template-columns:none}
.inline input{flex:1}
dl{display:grid;grid-template-columns:150px 1fr;gap:6px 12px;margin:0}
dt{color:#5b6570}
dd{margin:0;word-break:break-all}
section{margin-top:16px}
h2{font-size:15px;margin:0 0 8px;display:flex;gap:8px;align-items:center}
.st{font-size:12px;font-weight:600;padding:2px 8px;border-radius:99px;background:#e8ebe6;color:#4a535c}
.st.done{background:#dcefe8;color:#0d6b58}
.st.pending{background:#fdf1d8;color:#8a5a00}
.st.rejected{background:#fbefef;color:#8a1f1f}
ul.list{list-style:none;margin:0;padding:0}
ul.list li{padding:8px 0;border-bottom:1px solid #eceee9}
ul.list li:last-child{border:0}
code{font-size:13px}
`
