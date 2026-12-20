// Copyright (c) 2016 Rafał Pocztarski
// Released under MIT License (Expat) - see:
// https://github.com/rsp/node-static-http-servers/blob/master/LICENSE.md
const cluster = require( 'node:cluster');
var config =require('./conf.js');
var http = require('http');
var https = require('https');
const  blast = require('./blast2server');
const  commons = require('./commons');
const  annot = require('./annotator.js');
const  hcbin = require('./hcbin.js');
const  hcgenomap = require('./hcgenomap.js');
const  mulalbla = require ('./mulalbla.js');
var child_process = require('child_process');
const multer  = require('multer');     // multipart/form-data
const upload = multer({ dest: '/tmp/' });
var morgan = require('morgan');   // console middleware 
var annot3 =  require ('./annotator_3.js');
var auth = require('./authenticate.js');
var NodeCache = require( "node-cache" );
const { Console } = require('node:console');
const  cache = new NodeCache({useClones : false, forceString: false, stdTTL:3600});
const process = require( 'node:process');
var fs = require('fs');


var params = config.params;

global.HOME = params.HOME; //Server path
global.SQLSERV =params.SQLSERV; // '172.24.28.5'; 
global.SQLUSER = params.SQLUSER;
global.SQLPASS = params.SQLPASS;
global.METADATA ='';
global.SESSION= {};
global.logstream= null;

 var rfs = require('rotating-file-stream');

try {
	 logstream = rfs.createStream('secureLog.log', {
	  interval: config.params.rotatelogsinterval ,  // rotate daily 
 	 path : HOME+"/logs",
     compress :true
 	 
 	})
} catch (err) {console.log (err)}
 
 
 var path = require('path'); 
var express = require('express');
var app = express();

app.use(morgan(':date[custom]\t:method\t:status\t:ra\t:res[file-size]\t:total-time[0]\t:url\t:user-agent',{ stream: logstream }));
  morgan.token('host', function(req, res) {
    return res.hostname;
});
  morgan.token('ra', function(req, res) {
    let ip = req.ip ? req.ip :req.connection.remoteAddress;
       if (ip)
        return  ip.replace (/::ffff:/, "s");
        else return "noIP";

});



if (cluster.isPrimary) {


	initPrime();
	setInterval(function () { 
       initPrime();
    }, params.METADATARefresh);
    
    // Fork workers.
    let now = Date.now();
    for (let i = 0; i < 5  /*params.CPUs*/  ; i++) {
        let w = cluster.fork();
        w.living = now;
    }

    cluster.on('exit', (deadWorker, code, signal) =>{
       let now = Date.now();
        var worker = cluster.fork();
        worker.living = now;
        // Note the process IDs
        var newPID = worker.process.pid;
        var oldPID = deadWorker.process.pid;

        // Log the event
        console.log('worker ' + oldPID + ' died. Code: '+code+' Signal: '+signal);
        console.log('worker ' + newPID + ' born.');
        
         worker.send({action: 'METADATA' , value: METADATA});
         worker.send({action: 'store' , value: SESSION});

//         cluster_workers_alert (cluster, 'METADATA',METADATA);
//         cluster_workers_alert (cluster,'store',SESSION); 
    });

     cluster.on('message', (msg, m) =>{
         if (m.action == "store") {
         
         SESSION = m.session;
           cluster_workers_alert (cluster,'store',SESSION); 
        }
        else if (m.action == "isalive") {
        		//console.log('is alive '+ m.session+ " "+m.ts);
        	 for (const id in cluster.workers) { 
        	    if (cluster.workers[id].process.pid ==m.session) {
         	    	if (!cluster.workers[id].living) cluster.workers[id].living =Date.now();;
        	    	 let live =( m.ts - cluster.workers[id].living)/1000;
        	    	  cluster.workers[id].living = m.ts;
        	    	// console.log("worker "+m.session +" diff: "+ live+ " seconds") ;
        	    	
        	    	}
        	 }
        }
    });
    
		setInterval(function () {
		  let now = Date.now();
			for (let k1 in SESSION) {
			   
				for (let k2 in SESSION[k1]) {
				if (SESSION[k1][k2].ts ==-1) {
				// delete SESSION[k1][k2];
				 continue;
				}
				console.log(k1+" "+k2+ " "+ (now-SESSION[k1][k2].ts)+" "+params.CredentialsTimeOut);
					 if ( (now-SESSION[k1][k2].ts )>  params.CredentialsTimeOut) {
					 	SESSION[k1][k2].ts =-1;
					 	console.log ( k1+" "+k2+ "  timeout") ;
					 	 cluster_workers_alert (cluster,'store',SESSION);  
					 }
				}
			}
	
			
		}, 1000 * 60);  
		
		
		setInterval(function () {  // call :for living proofs
			for (const id in cluster.workers) {
				cluster.workers[id].send({
					action: 'respond' 
 				});
			}
		}, 1000 * 60);
		
		
		 setInterval(function () {  //  check living proofs
		  let now = Date.now();
			for (const id in cluster.workers) {
				let live = cluster.workers[id].living || now;
				if ((now - live) >  params.WorkerMaxSpleep)  {
				   let pid = cluster.workers[id].process.pid;
						console.log("process: "+pid + " is not responding for "+((now - live)/1000)+" seconds : killing process");
 						child_process.exec('kill -KILL '+ pid  );
						
				}
			}
		}, 1000 * 60);
 		  
} else {

// var path = require('path'); 
// var express = require('express');
// var app = express();


var localSESSION={};

// --- PHP 5.6 CLI SHIM (GET/POST/COOKIE/SERVER/FILES + CWD) ---
const PHP_ROOT = '/Users/Shared/THESERVER';
const PHP_BIN  = '/usr/bin/php'; // sesuaikan dengan hasil `which php`

const PHP_BOOTSTRAP = `
parse_str(getenv('QUERY_STRING') ?: '', $_GET);
$raw = file_get_contents('php://input');
$ct  = getenv('CONTENT_TYPE') ?: '';
if (stripos($ct, 'application/x-www-form-urlencoded') !== false) {
  parse_str($raw, $_POST);
} elseif (preg_match('/boundary=(.*)$/i', $ct, $m)) {
  $boundary = trim($m[1], '"');
  $parts = explode('--' . $boundary, $raw);
  foreach ($parts as $part) {
    if ($part === '' || $part === '--' || $part === "--\\r\\n") continue;
    $part = ltrim($part, "\\r\\n");
    $split = explode("\\r\\n\\r\\n", $part, 2);
    if (count($split) < 2) continue;
    list($hdr, $val) = $split;
    $val = preg_replace('/(\\r\\n)?--$/', '', $val);
    $val = substr($val, -2) === "\\r\\n" ? substr($val, 0, -2) : $val;
    if (preg_match('/name="([^"]+)"/', $hdr, $nm)) {
      $field = $nm[1];
      if (preg_match('/filename="([^"]*)"/', $hdr, $fm)) {
        $tmp = tempnam(sys_get_temp_dir(), 'phpup_');
        file_put_contents($tmp, $val);
        $_FILES[$field] = array(
          'name' => $fm[1],
          'type' => preg_match('/Content-Type:\\s*([^\\r\\n]+)/i', $hdr, $tm) ? trim($tm[1]) : 'application/octet-stream',
          'tmp_name' => $tmp,
          'error' => UPLOAD_ERR_OK,
          'size' => strlen($val),
        );
      } else {
        $_POST[$field] = $val;
      }
    }
  }
}
foreach (explode('; ', getenv('HTTP_COOKIE') ?: '') as $kv) {
  if ($kv !== '' && strpos($kv, '=') !== false) {
    list($k, $v) = explode('=', $kv, 2);
    $_COOKIE[trim($k)] = urldecode($v);
  }
}
$_SERVER = array_merge($_SERVER, array(
  'REQUEST_METHOD'  => getenv('REQUEST_METHOD') ?: 'GET',
  'QUERY_STRING'    => getenv('QUERY_STRING') ?: '',
  'REQUEST_URI'     => getenv('REQUEST_URI') ?: '/',
  'SCRIPT_FILENAME' => getenv('SCRIPT_FILENAME') ?: '',
  'DOCUMENT_ROOT'   => getenv('DOCUMENT_ROOT') ?: '',
  'CONTENT_TYPE'    => $ct,
  'CONTENT_LENGTH'  => getenv('CONTENT_LENGTH') ?: '0',
  'HTTP_COOKIE'     => getenv('HTTP_COOKIE') ?: '',
  'REMOTE_ADDR'     => getenv('REMOTE_ADDR') ?: '127.0.0.1',
));
$_REQUEST = array_merge($_GET, $_POST, $_COOKIE);
$cwd = getenv('PHP_CWD');
if ($cwd && is_dir($cwd)) { @chdir($cwd); }
`;

const PHP_BOOTSTRAP_PATH = '/tmp/node_php56_bootstrap.php';
try { fs.writeFileSync(PHP_BOOTSTRAP_PATH, PHP_BOOTSTRAP); } catch (e) {}

app.all(/\.php(\?.*)?$/, (req, res, next) => {
  const rawUrl = req.originalUrl || req.url || '';
  const [cleanPath, queryString = ''] = rawUrl.split('?');
  const safeRel = path.normalize(cleanPath).replace(/^(\.\.[/\\])+/, '');
  const filePath = path.resolve(PHP_ROOT, '.' + safeRel);

  if (filePath !== PHP_ROOT && !filePath.startsWith(PHP_ROOT + path.sep)) {
    return res.status(403).send('Forbidden');
  }
  if (!fs.existsSync(filePath) || fs.statSync(filePath).isDirectory()) {
    return next();
  }

  const chunks = [];
  req.on('data', (c) => chunks.push(c));
  req.on('end', () => {
    const body = Buffer.concat(chunks);
    const reqCwd = req.headers['x-cwd'] || path.dirname(filePath);
    const child = child_process.spawn(
      PHP_BIN,
      ['-d', 'display_errors=1', '-d', `auto_prepend_file=${PHP_BOOTSTRAP_PATH}`, filePath],
      {
        cwd: fs.existsSync(reqCwd) ? reqCwd : path.dirname(filePath),
        env: {
          ...process.env,
          PATH: '/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin:' + (process.env.PATH || ''),
          REQUEST_METHOD: req.method,
          QUERY_STRING: queryString,
          REQUEST_URI: rawUrl,
          SCRIPT_FILENAME: filePath,
          DOCUMENT_ROOT: PHP_ROOT,
          CONTENT_TYPE: req.headers['content-type'] || '',
          CONTENT_LENGTH: String(body.length),
          HTTP_COOKIE: req.headers['cookie'] || '',
          REMOTE_ADDR: (req.ip || req.socket.remoteAddress || '').replace(/^::ffff:/, ''),
          PHP_CWD: String(reqCwd),
        },
      }
    );

    const out = [];
    const errOut = [];
    let responded = false;

    const timer = setTimeout(() => {
      if (!responded) {
        responded = true;
        child.kill('SIGKILL');
        res.status(504).send('PHP timeout');
      }
    }, 30000);

    child.stdout.on('data', (d) => out.push(d));
    child.stderr.on('data', (d) => errOut.push(d));
    child.on('error', (err) => {
      clearTimeout(timer);
      if (!responded) {
        responded = true;
        res.status(500).send(err.message);
      }
    });
    child.on('close', (code) => {
      clearTimeout(timer);
      if (!responded) {
        responded = true;
        const buf = Buffer.concat(out.length ? out : errOut);
        res.status(code === 0 ? 200 : 500)
           .type('text/html; charset=utf-8')
           .send(buf);
      }
    });

    if (body.length) child.stdin.write(body);
    child.stdin.end();
  });
});
// --- END PHP 5.6 CLI SHIM ---
	
		// console.log("worker message = localSESSION "+JSON.stringify(localSESSION).length ); 
	});  
  
 app.use(express.json({limit: '100mb'}));
 app.use(express.urlencoded({limit: '100mb', extended: true, parameterLimit: 500000}));
 app.use((err, req, res, next) => {
 res.status(520).end("!an error occured:\n"+err);
});  

app.set('view engine', 'ejs');
app.set('views', path.join(__dirname, 'views'));


// var fs = require('fs');
const {
    trueCasePathSync
} = require('true-case-path');



 
global.ERROR=decodeURIComponent("%3CHTML%3E%0A%3CHEAD%3E%0A%3Ctitle%3EOops.%20File%20not%20found!%3C%2Ftitle%3E%0A%3Cstyle%3E%0A.fourOfour%0A%7B%0A%09%20color%3A%20red%3B%0A%09%20transform%3Arotate(-90deg)%3B%0A%09%20border-bottom%3A1px%20solid%20grey%3B%0A%7D%0A%3C%2Fstyle%3E%0A%3C%2FHEAD%3E%0A%3Cbody%20background%3D%22%2Fgraphics%2F2bckgrnd.gif%22%20style%3D%22font-family%3Aarial%22%3E%0A%20%3Cbr%3E%0A%3Ctable%20border%3D%220%22%20cellpadding%3D%2215%22%20cellspacing%3D15%20%20width%3D1000px%3E%0A%09%3Ctr%3E%0A%09%09%3Ctd%20%20class%3D%22fourOfour%22%20%3E%0A%09%09%3Cfont%20style%3Dfont-size%3A256px%3B%3E4%3C%2Ffont%3E%3Cfont%20style%3Dfont-size%3A126px%3B%3E0%3C%2Ffont%3E%3Cfont%20style%3D%22font-size%3A156px%3B%22%3E4%3C%2Ffont%3E%20%0A%09%09%3C%2Ftd%3E%0A%09%09%3Ctd%20style%3Dvertical-align%3Atop%20%3E%3Cbr%3E%0A%09%09%3Cfont%20style%3Dfont-size%3A32px%3Bfont-weight%3Anormal%20%3E%3Cb%3EError!%20The%20requested%20file%20was%20not%20found%20or%20is%20not%20available.%3C%2Fb%3E%3Cspan%20style%3D%22font-size%3A12px%3Bcolor%3Ablue%3Bvertical-align%3A-200px%3B%22%20%3E%0A%09%09%3Cbr%3E%20%0A%09%09%3Cdiv%3EThe%20status%20code%20was%3A%20404%20Not%20Found%20%20%3Cbr%3E%3CIMG%20alt%3D%22a%20camel%22%20SRC%3D%22%2FGraphics%2FACamel.gif%22%20WIDTH%3D32%20HEIGHT%3D32%20ALIGN%3Dbottom%3E%3Cspan%20style%3Dcolor%3Ablack%3E%20It's%20a%20long%20way%20home!%3C%2Fspan%3E%3C%2Fdiv%3E%0A%20%09%09%3C%2Fspan%3E%0A%20%09%09%3C%2Ffont%3E%0A%09%09%3C%2Ftd%3E%0A%09%3C%2Ftr%3E%0A%20%3C%2Ftable%3E%0A%3C%2FBODY%3E%0A%3C%2FHTML%3E%0A");
global.BADREQUEST=decodeURIComponent("%3CHTML%3E%0A%3CHEAD%3E%0A%3Ctitle%3EOops.%20File%20not%20found!%3C%2Ftitle%3E%0A%3Cstyle%3E%0A.fourOfour%0A%7B%0A%09%20color%3A%20red%3B%0A%09%20transform%3Arotate(-90deg)%3B%0A%09%20border-bottom%3A1px%20solid%20grey%3B%0A%7D%0A%3C%2Fstyle%3E%0A%3C%2FHEAD%3E%0A%3Cbody%20background%3D%22%2Fgraphics%2F2bckgrnd.gif%22%20style%3D%22font-family%3Aarial%22%3E%0A%20%3Cbr%3E%3Cbr%3E%0A%3Ctable%20border%3D%220%22%20cellpadding%3D%2215%22%20cellspacing%3D15%20%20width%3D1000px%3E%0A%09%3Ctr%3E%0A%09%09%3Ctd%20class%3D%22fourOfour%22%20%3E%0A%09%09%3Cfont%20style%3Dfont-size%3A256px%3B%3E4%3C%2Ffont%3E%3Cfont%20style%3Dfont-size%3A126px%3B%3E0%3C%2Ffont%3E%3Cfont%20style%3D%22font-size%3A156px%3B%22%3E0%3C%2Ffont%3E%20%0A%09%09%3C%2Ftd%3E%0A%09%09%3Ctd%20style%3Dvertical-align%3Atop%20%3E%20%0A%09%09%3Cfont%20style%3Dfont-size%3A32px%3Bfont-weight%3Anormal%20%3E%3Cb%3EBad%20Request%3C%2Fb%3E%0A%09%09%3Cspan%20style%3Dfont-size%3A22px%3E%3Cbr%3EYour%20request%20cannot%20be%20processed%20due%20to%3A%20%0A%09%09%3Cbr%3Emalformed%20request%20syntax%20or%0A%09%09%3Cbr%3Esize%20too%20large%20or%0A%09%09%3Cbr%3Einvalid%20request%20message%20framing%20or%0A%09%09%3Cbr%3E%20deceptive%20request%20routing%3C%2Fspan%3E%3Cbr%3E%0A%09%3Cspan%20style%3D%22font-size%3A12px%3Bcolor%3Ablue%3Bvertical-align%3A-200px%3B%22%20%3E%0A%09%09%3Cbr%3E%3Cbr%3E%20%3Cbr%3E%3Cbr%3E%20%3Cbr%3E%3Cbr%3E%20%0A%09%09%3Cdiv%3EThe%20status%20code%20was%3A%20400%20Bad%20request%20%20%3Cbr%3E%3C%2Fdiv%3E%0A%20%09%09%3C%2Fspan%3E%0A%20%09%09%3C%2Ffont%3E%0A%09%09%3C%2Ftd%3E%0A%09%3C%2Ftr%3E%0A%20%3C%2Ftable%3E%0A%3C%2FBODY%3E%0A%3C%2FHTML%3E%0A");
global.js4 = decodeURIComponent('%3Clink%20rel%3Dstylesheet%20href%3D%2Fgenomics%2Fblue%2Fstyle.css%20type%3Dtext%2Fcss%20%2F%3E%3Cscript%20src%3D%2Fgenomics%2Fscripts%2Fjquery-1.2.6.js%20type%3Dtext%2Fjavascript%3E%3C%2Fscript%3E%3Cscript%20src%3D%2Fgenomes%2Fr_tgamma%2Ftgam_GAMMAIRRAD.js%20type%3Dtext%2Fjavascript%3E%3C%2Fscript%3E%3Cscript%20src%3D%2Fgenomics%2Fscripts%2Fjquery.tablesorter.js%20type%3Dtext%2Fjavascript%3E%3C%2Fscript%3E%3Cscript%20type%3D%22text%2Fjavascript%22%20language%3D%22Javascript1.2%22%3Evar%20table%3D%22%3Ctable%20bgcolor%3D%23FFFFF%20border%3D0%20cellspacing%3D1%20cellpadding%3D3%3E%3Ctr%3E%3Cth%20bgcolor%3D%23336699%3E%3Cp%20align%3Dleft%3E%3Cfont%20size%3D-1%20face%3DArial%20color%3D%23FFFFFF%3E%3Ci%3EView%20results%20for%3A%20%26nbsp%3Biid%26nbsp%3B%26nbsp%3B%3Ca%20href%3Djavascript%3Avoid(0)%3B%20onclick%3DcClick()%3E%3Cfont%20color%3D%23FF0000%3EClose%3C%2Ffont%3E%3C%2Fa%3E%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fth%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Ftgam%2Fannotator.acgi%24genomapAnnot%40%40tgam%40%3Fdefline%3Diid%26tgam_gbnr_%26template%3Dgenomes%3Ar_tgamma%3Atgamannot%3Atgam%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3EHits%20in%20GenBank%20NR%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Ftgam%2Fannotator.acgi%24genomapAnnot%40%40tgam%40%3Fdefline%3Diid%26tgam_swiss_%26template%3Dgenomes%3Ar_tgamma%3Atgamannot%3Atgam%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3EHits%20in%20SWISSPROT%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Ftgam%2Fannotator.acgi%24genomapAnnot%40%40tgam%40%3Fdefline%3Diid%26tgam_pfam_%26template%3Dgenomes%3Ar_tgamma%3Atgamannot%3Atgam%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3EHits%20in%20HMMER%20Pfam%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Ca%20href%3D%2Fcgis%2Ftgam%2Fannotator.acgi%24genomapAnnot%40%40tgam%40%3Fdefline%3Diid%26tgam_fullgen_%26template%3Dgenomes%3Ar_tgamma%3Atgamannot%3Atgam%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3EHits%20in%20Full%20Genomes%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Ftgam%2Fannotator.acgi%24genomapAnnot%40%40tgam%40%3Fdefline%3Diid%26tgam_cog_%26template%3Dgenomes%3Ar_tgamma%3Atgamannot%3Atgam%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3EHits%20in%20KOG%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Ftgam%2Fannotator.acgi%24genomapAnnot%40%40tgam%40%3Fdefline%3Diid%26tgam_paralog_%26template%3Dgenomes%3Ar_tgamma%3Atgamannot%3Atgam%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3EView%20Paralogs%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Ftgam%2Fannotator.acgi%24genomapAnnot%40%40tgam%40%3Fdefline%3Diid%26tgam_hitspsi_%26template%3Dgenomes%3Ar_tgamma%3Atgamannot%3Atgam%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3EHits%20in%20nr%3A%20psi-BLAST%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Ftgam%2Fannotator.acgi%24genomapAnnot%40%40tgam%40%3Fdefline%3Diid%26tgam_mb_data_%26template%3Dgenomes%3Ar_tgamma%3Atgamannot%3Atgam%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3EMembrane%20Data%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Ftgam%2Fannotator.acgi%24genomapAnnot%40%40tgam%40%3Fdefline%3Diid%26tgam_ipr_data_%26template%3Dgenomes%3Ar_tgamma%3Atgamannot%3Atgam%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3EInterProScan%20Data%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Ftgam%2Fannotator.acgi%24genomapAnnot%40%40tgam%40%3Fdefline%3Diid%26tgam_cdd_data_%26template%3Dgenomes%3Ar_tgamma%3Atgamannot%3Atgam%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3ECDD%20Data%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Ftgam%2Fannotator.acgi%24genomapAligned%40%40tgamGTG%40%3Fgene_to_go%3Diid%26go_gene_kexpliciterange%3D25000%26tgamGTG_dir%3Dfalse%26kexpliciteminnames%3D120000%26kexpliciteingenes%3D100000%26kexpliciteframe%3D6000%2520150%26genomes%3Dall%26template%3Dgenomes%3Ar_tgamma%3AtgamGTGannot%3AtgamGTG%26dispframe%3Dblast%26offset%3D0%26zoom_factor%3D2%26tgamGTGleft_bound%3D1%26tgamGTGright_bound%3D1%26popup%3D%26colorsk%3Dnr%20target%3Dextern%3E%20%3Cfont%20size%3D-1%20face%3DArial%3E%20%3Ci%3E%20%3Cb%3E%20Go%20to%20map%3C%2Fb%3E%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3Diid.gget_orf%20target%3Dextern%3E%20%3Cfont%20size%3D-1%20face%3DArial%3E%20%3Ci%3E%20Get%20Sequence%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Ftgam%2Fannotator.acgi%24genomapAnnot%40%40tgam%40%3Fdefline%3Diid%26tgam_gbXref_%26template%3Dgenomes%3Ar_tgamma%3Atgamannot%3Atgam%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3ECurrent%20Annotation%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Ftgam%2Fannotator.acgi%24genomapAnnot%40%40tgam%40%3Fdefline%3Diid%26tgam_annotresub_%26template%3Dgenomes%3Ar_tgamma%3Atgamannot%3Atgam%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3ERe-submit%20last%20annotation%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3C%2Ftable%3E%22%3Bfunction%20menu%20(x)%20%7Breg1%20%3D%20%2Fiid%2Fg%3Breg2%20%3D%20%2F%5B0-9%5D%2Fg%3Bktable%20%3D%20table.replace(reg1%2Cx)%3Boverlib(ktable%2CSTICKY%2CCLOSECLICK%2CVAUTO%2CHAUTO%2CFULLHTML)%3B%7D%3C%2Fscript%3E%3Cscript%20src%3D%22%2Fgenomap%2Foverlib.js%22%20type%3D%22text%2Fjavascript%22%20language%3D%22Javascript1.2%22%3E%3C%2Fscript%3E%3Cscript%20type%3D%22text%2Fjavascript%22%3E%24(document).ready(function()%7B%24(%22table%22).tablesorter()%3B%20filterData(%24(%22table%22))%3B%7D)%3B%3C%2Fscript%3E%3Cdiv%20id%3D%22overDiv%22%20style%3D%22position%3Aabsolute%3B%20visibility%3Ahidden%3Bz-index%3A0%3B%22%3E%3C%2Fdiv%3E');
global.js1="%3Cscript%20language%3DJavaScript%3E%0A%20%20%20%20function%20wrapit(def%2C%20capt)%20%7B%0A%20%20%20%20%20%20%20%20cs%20%3D%20top.gform.document.DE.colorsk.selectedIndex%3B%0A%20%20%20%20%20%20%20%20re1%20%3D%20%2F%20%2B%3Chr%3E%2F%3B%0A%20%20%20%20%20%20%20%20re%20%3D%20%2F(.%2B)(%20%2B%3Chr%3E)(.%2B)%2F%3B%0A%20%20%20%20%20%20%20%20re2%20%3D%20%2F(%5B%5E%20%5D%2B)(.%2B)%2F%3B%0A%20%20%20%20%20%20%20%20if%20(cs%20%3C%206)%20%7B%0A%20%20%20%20%20%20%20%20%20%20%20%20if%20(re1.test(def))%20%7B%0A%20%20%20%20%20%20%20%20%20%20%20%20%20%20%20%20newstr%20%3D%20def.replace(re%2C%20%22%3Cb%3E%241%3C%2Fb%3E%242%3Ci%3EBEST%20MATCH%3A%20%243%3C%2Fi%3E%22)%3B%0A%20%20%20%20%20%20%20%20%20%20%20%20%20%20%20%20newdef%20%3D%20def.replace(re1%2C%20%22%20%23%23%23%20BEST%20MATCH%3A%22)%3B%0A%20%20%20%20%20%20%20%20%20%20%20%20%7D%20else%20%7B%0A%20%20%20%20%20%20%20%20%20%20%20%20%20%20%20%20n%20%3D%20def.replace(re2%2C%20%22%241%22)%3B%0A%20%20%20%20%20%20%20%20%20%20%20%20%20%20%20%20newstr%20%3D%20%22%3Cb%3E%22%20%2B%20n%20%2B%20%22%3C%2Fb%3E%3Chr%3E%3Ci%3EBEST%20MATCH%3A%22%20%2B%20def%20%2B%20%22%3C%2Fi%3E%22%3B%0A%20%20%20%20%20%20%20%20%20%20%20%20%20%20%20%20newdef%20%3D%20def.replace(re2%2C%20%22%241%20%23%23%23%20BEST%20MATCH%3A%242%22)%3B%0A%20%20%20%20%20%20%20%20%20%20%20%20%7D%0A%20%20%20%20%20%20%20%20%7D%20else%20%7B%0A%20%20%20%20%20%20%20%20%20%20%20%20newstr%20%3D%20newdef%20%3D%20def%3B%0A%20%20%20%20%20%20%20%20%7D%0A%20%20%20%20%20%20%20%20top.gform.document.DDE.defline.value%20%3D%20newdef.slice(0%2C%20500)%3B%0A%20%20%20%20%20%20%20%20overlib(newstr%2C%20CAPTION%2C%20capt%2C%20VAUTO%2C%20WIDTH%2C%20300)%3B%0A%20%20%20%20%7D%0A%3C%2Fscript%3E%0A%3CSCRIPT";
global.js2 = decodeURIComponent("%3Cscript%20type%3D%22text%2Fjavascript%22%20language%3D%22Javascript1.2%22%3Evar%20table%3D%22%3CTABLE%20BORDER%3D0%20CELLSPACING%3D1%20CELLPADDING%3D3%3E%3CTR%3E%3CTH%20BGCOLOR%3D%23336699%3E%3CP%20ALIGN%3Dleft%3E%3CFONT%20SIZE%3D-1%20FACE%3DArial%20COLOR%3D%23FFFFFF%3E%3CI%3EView%20results%20for%3A%20%26nbsp%3Biid%26nbsp%3B%26nbsp%3B%3C%2FI%3E%3C%2FFONT%3E%3CA%20HREF%3Djavascript%3Avoid(0)%3B%20onclick%3DcClick()%3E%3CFONT%20SIZE%3D-1%20FACE%3DArial%20COLOR%3D%23FF0000%3E%3CI%3EClose%3C%2FI%3E%3C%2FFONT%3E%3C%2FA%3E%3C%2FTH%3E%3C%2FTR%3E%3CTR%3E%3CTD%20BGCOLOR%3D%23CCCCFF%3E%3CP%3E%3CA%20HREF%3D%2Fcgis%2Fr_klact%2Fannotator.acgi%24genomapAnnot%40%40ROOT%40%3Fdefline%3Diid%26ROOT_seeblast_%26template%3Dgenomes%3Ar_klactis%3AROOTannot%3AROOT%20TARGET%3Dextern%3E%3CFONT%20SIZE%3D-1%20FACE%3DArial%3E%3CI%3EHits%20in%20SWISSPROT%2BtrEMBL%3C%2FI%3E%3C%2FFONT%3E%3C%2FA%3E%3C%2FTD%3E%3C%2FTR%3E%3CTR%3E%3CTD%20BGCOLOR%3D%23CCCCFF%3E%3CP%3E%3CA%20HREF%3D%2Fcgis%2Fr_klact%2Fannotator.acgi%24genomapAnnot%40%40ROOT%40%3Fdefline%3Diid%26ROOT_swiss_%26template%3Dgenomes%3Ar_klactis%3AROOTannot%3AROOT%20TARGET%3Dextern%3E%3CFONT%20SIZE%3D-1%20FACE%3DArial%3E%3CI%3EHits%20in%20SWISSPROT%3C%2FI%3E%3C%2FFONT%3E%3C%2FA%3E%3C%2FTD%3E%3C%2FTR%3E%3CTR%3E%3CTD%20BGCOLOR%3D%23CCCCFF%3E%3CP%3E%3CA%20HREF%3D%2Fcgis%2Fr_klact%2Fannotator.acgi%24genomapAnnot%40%40ROOT%40%3Fdefline%3Diid%26ROOT_hemiascA_%26template%3Dgenomes%3Ar_klactis%3AROOTannot%3AROOT%20TARGET%3Dextern%3E%3CFONT%20SIZE%3D-1%20FACE%3DArial%3E%3CI%3EHits%20in%20hemiascomycota%3C%2FI%3E%3C%2FFONT%3E%3C%2FA%3E%3C%2FTD%3E%3C%2FTR%3E%3CTR%3E%3CTD%20BGCOLOR%3D%23CCCCFF%3E%3CP%3E%3CA%20HREF%3D%2Fcgis%2Fr_klact%2Fannotator.acgi%24genomapAnnot%40%40ROOT%40%3Fdefline%3Diid%26ROOT_yeast_%26template%3Dgenomes%3Ar_klactis%3AROOTannot%3AROOT%20TARGET%3Dextern%3E%3CFONT%20SIZE%3D-1%20FACE%3DArial%3E%3CI%3EHits%20in%20Yeast%3C%2FI%3E%3C%2FFONT%3E%3C%2FA%3E%3C%2FTD%3E%3C%2FTR%3E%3CTR%3E%3CTD%20BGCOLOR%3D%23CCCCFF%3E%3CP%3E%3CA%20HREF%3D%2Fcgis%2Fr_klact%2Fannotator.acgi%24genomapAnnot%40%40ROOT%40%3Fdefline%3Diid%26ROOT_calb_%26template%3Dgenomes%3Ar_klactis%3AROOTannot%3AROOT%20TARGET%3Dextern%3E%3CFONT%20SIZE%3D-1%20FACE%3DArial%3E%3CI%3EHits%20in%20C.%20albicans%3C%2FI%3E%3C%2FFONT%3E%3C%2FA%3E%3C%2FTD%3E%3C%2FTR%3E%3CTR%3E%3CTD%20BGCOLOR%3D%23CCCCFF%3E%3CP%3E%3CA%20HREF%3D%2Fcgis%2Fr_klact%2Fannotator.acgi%24genomapAnnot%40%40ROOT%40%3Fdefline%3Diid%26ROOT_pfam_%26template%3Dgenomes%3Ar_klactis%3AROOTannot%3AROOT%20TARGET%3Dextern%3E%3CFONT%20SIZE%3D-1%20FACE%3DArial%3E%3CI%3EHits%20in%20HMMER%20Pfam%3C%2FI%3E%3C%2FFONT%3E%3C%2FA%3E%3C%2FTD%3E%3C%2FTR%3E%3CTR%3E%3CTD%20BGCOLOR%3D%23CCCCFF%3E%3CP%3E%3CA%20HREF%3D%2Fcgis%2Fr_klact%2Fannotator.acgi%24genomapAnnot%40%40ROOT%40%3Fdefline%3Diid%26ROOT_cog_%26template%3Dgenomes%3Ar_klactis%3AROOTannot%3AROOT%20TARGET%3Dextern%3E%3CFONT%20SIZE%3D-1%20FACE%3DArial%3E%3CI%3EHits%20in%20KOG%3C%2FI%3E%3C%2FFONT%3E%3C%2FA%3E%3C%2FTD%3E%3C%2FTR%3E%3CTR%3E%3CTD%20BGCOLOR%3D%23CCCCFF%3E%3CP%3E%3CA%20HREF%3D%2Fcgis%2Fr_klact%2Fannotator.acgi%24genomapAnnot%40%40ROOT%40%3Fdefline%3Diid%26ROOT_ipr_data_%26template%3Dgenomes%3Ar_klactis%3AROOTannot%3AROOT%20TARGET%3Dextern%3E%3CFONT%20SIZE%3D-1%20FACE%3DArial%3E%3CI%3EInterPro%20Data%3C%2FI%3E%3C%2FFONT%3E%3C%2FA%3E%3C%2FTD%3E%3C%2FTR%3E%3CTR%3E%3CTD%20BGCOLOR%3D%23CCCCFF%3E%3CP%3E%3CA%20HREF%3D%2Fcgis%2Fr_klact%2Fannotator.acgi%24genomapAligned%40%40r_klactGTG%40%3Fgene_to_go%3Diid%26go_gene_kexpliciterange%3D25000%26r_klactGTG_dir%3Dfalse%26kexpliciteminnames%3D120000%26kexpliciteingenes%3D100000%26kexpliciteframe%3D6000%2520150%26genomes%3Dall%26template%3Dgenomes%3Ar_klactis%3Ar_klactGTGannot%3Ar_klactGTG%26dispframe%3Dblast%26offset%3D0%26zoom_factor%3D2%26r_klactGTGleft_bound%3D1%26r_klactGTGright_bound%3D1%26popup%3D%26colorsk%3Dsptremb%20TARGET%3Dextern%3E%3CFONT%20SIZE%3D-1%20FACE%3DArial%3E%3CB%3E%3CI%3EGo%20to%20map%3C%2FI%3E%3C%2FB%3E%3C%2FFONT%3E%3C%2FA%3E%3C%2FTD%3E%3C%2FTR%3E%3CTR%3E%3CTD%20BGCOLOR%3D%23CCCCFF%3E%3CP%3E%3CA%20HREF%3Diid.gget_orf%20TARGET%3Dextern%3E%3CFONT%20SIZE%3D-1%20FACE%3DArial%3E%3CI%3EGet%20Sequence%3C%2FI%3E%3C%2FFONT%3E%3C%2FA%3E%3C%2FTD%3E%3C%2FTR%3E%3C%2FTABLE%3E%22%3Bfunction%20menu%20(x)%20%7Breg1%20%3D%20%2Fiid%2Fg%3Breg2%20%3D%20%2F%5B0-9%5C.%5D%2Fg%3Breg3%20%3D%20%2FROOT%2Fg%3Broot%20%3D%20x.replace(reg2%2C%22%22)%3Bktable%20%3D%20table.replace(reg1%2Cx)%3Bktable%20%3D%20ktable.replace(reg3%2Croot)%3Boverlib(ktable%2CSTICKY%2CCLOSECLICK%2CVAUTO%2CHAUTO%2CFULLHTML)%3B%7D%3C%2Fscript%3E%3Cscript%20src%3D%22%2Fgenomap%2Foverlib.js%22%20type%3D%22text%2Fjavascript%22%20language%3D%22Javascript1.2%22%3E%3C%2Fscript%3E%3Cdiv%20id%3D%22overDiv%22%20style%3D%22position%3Aabsolute%3B%20visibility%3Ahidden%3Bz-index%3A0%3B%22%3E%3C%2Fdiv%3E");
global.js6 = decodeURIComponent("%3Clink%20rel%3Dstylesheet%20href%3D%2Fgenomics%2Fblue%2Fstyle.css%20type%3Dtext%2Fcss%20%2F%3E%3Clink%20rel%3D'stylesheet'%20type%3D'text%2Fcss'%20href%3D'%2Fprojects%2Fevoldeep%2Fevoldeep.css'%2F%3E%3Cscript%20type%3D'text%2Fjavascript'%20language%3D'Javascript1.2'%20src%3D'%2Fgenomics%2Fscripts%2Fjquery.js'%2F%3E%3C%2Fscript%3E%3Cscript%20src%3D%2Fgenomics%2Fscripts%2Fjquery.tablesorter.js%20type%3Dtext%2Fjavascript%20%2F%3E%3C%2Fscript%3E%3Cscript%20type%3D'text%2Fjavascript'%20language%3D'Javascript1.2'%20src%3D'%2Fprojects%2Fevoldeep%2Fevoldeep.js'%2F%3E%3C%2Fscript%3E%3Cscript%20type%3D'text%2Fjavascript'%20language%3D'Javascript1.2'%20%2F%3E%20var%20url%20%3D%20'%2Fcgis%2Fdra_ds%2Fdra_ds.acgi%24genomapAnnot%40%40evoldeep%40%3Fdefline%3Diid%26'%3B%20var%20tplt%20%3D%20'%26template%3Dgenomes%3Adra_ds%3Adra_dsannot%3A'%3B%20var%20table%20%3D%20'%3Ctable%20bgcolor%3D%23FFFFF%20cellspacing%3D1%20cellpadding%3D3%20class%3Dovermenu%3E%3Ctr%3E%3Cth%20bgcolor%3D%23666666%3E%3Cp%20align%3Dleft%3E%3Cfont%20color%3D%23FFFFFF%3E%20View%20results%20for%3A%20%26nbsp%3Biid%26nbsp%3B%26nbsp%3B%3Ca%20href%3Djavascript%3Avoid(0)%3B%20onclick%3DcClick()%3E%3Cfont%20color%3D%23FF0000%3EClose%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ffont%3E%3C%2Fth%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23eaeaea%3E%3Ca%20href%3D'%20%2B%20url%20%2B%20'evoldeep_digest_'%20%2B%20tplt%20%2B%20'%20target%3Ddigest%3E%20Results%20Digest%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23eaeaea%3E%3Ca%20href%3D'%20%2B%20url%20%2B%20'evoldeep_gbnr_'%20%2B%20tplt%20%2B%20'%20target%3Dgb%3E%20Hits%20in%20GenBank%20RefSeq%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23eaeaea%3E%3Ca%20href%3D'%20%2B%20url%20%2B%20'evoldeep_ipr_'%20%2B%20tplt%20%2B%20'%20target%3Dswiss%3E%20Hits%20in%20INTERPRO%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23eaeaea%3E%3Ca%20href%3D'%20%2B%20url%20%2B%20'evoldeep_cog_'%20%2B%20tplt%20%2B%20'%20target%3Dcog%3E%20Hits%20in%20COG%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23eaeaea%3E%3Ca%20href%3D'%20%2B%20url%20%2B%20'evoldeep_cdd_data_'%20%2B%20tplt%20%2B%20'%20target%3Dcdd%3EHits%20in%20CDD%20%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23eaeaea%3E%3Ca%20href%3Diid.dra_ds%20target%3Dgseq%3E%20Get%20Sequence%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3CTR%3E%3CTD%20BGCOLOR%3D%23eaeaea%3E%3CP%3E%3CA%20HREF%3D%2Fcgis%2Fdra_ds%2Fdra_ds.acgi%24genomapAligned%40%40evoldeepGTG%40%3Fgene_to_go%3Diid%26go_gene_kexpliciterange%3D25000%26evoldeepGTG_dir%3Dfalse%26kexpliciteminnames%3D120000%26kexpliciteingenes%3D100000%26kexpliciteframe%3D6000%2520150%26genomes%3Dall%26template%3Dgenomes%3Adra_ds%3Adra_dsannot%3AevoldeepGTG%26dispframe%3Dblast%26offset%3D0%26zoom_factor%3D2%26evoldeepGTGleft_bound%3D1%26evoldeepGTGright_bound%3D1%26popup%3D%26colorsk%3Dsptremb%20TARGET%3Dextern%3E%20Go%20to%20map%20%3C%2FA%3E%3C%2FTD%3E%3C%2FTR%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23eaeaea%3E%3Ca%20href%3D'%20%2B%20url%20%2B%20'evoldeep_gbXref_'%20%2B%20tplt%20%2B%20'%20target%3Dannot%3E%20Current%20Annotation%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23eaeaea%3E%3Cra%20href%3D'%20%2B%20url%20%2B%20'evoldeep_annotresub_'%20%2B%20tplt%20%2B%20'%20target%3Dsub%3E%20Re-submit%20last%20annotation%3C%2Fra%3E%3C%2Ftd%3E%3C%2Ftr%3E%3C%2Ftable%3E'%3B%20function%20menu(x)%20%7B%20reg1%20%3D%20%2Fiid%2Fg%3B%20reg2%20%3D%20%2F%5B0-9%5D%2Fg%3B%20ktable%20%3D%20table.replace(reg1%2C%20x)%3B%20overlib(ktable%2C%20STICKY%2C%20CLOSECLICK%2C%20VAUTO%2C%20HAUTO%2C%20FULLHTML)%3B%20%7D%3C%2Fscript%3E%3Cscript%20src%3D'%2Fgenomap%2Foverlib.js'%20type%3D'text%2Fjavascript'%20language%3D'Javascript1.2'%2F%3E%3C%2Fscript%3E%3Cdiv%20id%3D'overDiv'%20style%3D'position%3Aabsolute%3B%20visibility%3Ahidden%3Bz-index%3A0%3B'%2F%3E%3C%2Fdiv%3E%3Cscript%20type%3Dtext%2Fjavascript%20%3E%20%24(document).ready(function()%20%7B%20%24('table').tablesorter()%3B%20%24('%23totext').live('click'%2C%20function()%20%7B%20textify()%3B%20%7D)%3B%20%24('.fosmid_menu').live('click'%2C%20function()%20%7B%20annot_Ajax(this)%3B%20%7D)%3B%20%24('.orf_').live('click'%2C%20function()%20%7B%20menu(this.innerHTML)%20%7D)%3B%20%24('.staticdata').live('click'%2C%20function()%20%7B%20toggle_case(this)%3B%20%7D)%3B%20%7D)%3B%3C%2Fscript%3E%3Cstyle%3E.staticdata%20%7B%20font-size%3A%2011px%3B%20font-family%3A'Helvetica%20Neue%20Light'%2C%20sans-serif%3Btext-transform%3Anone%3Bwhite-space%3Anormal%3Bpadding-right%3A5px%3Bpadding-left%3A5px%3Bwidth%3A50px%3Btext-decoration%3Anone%3Bvertical-align%3Atop%7D%3C%2Fstyle%3E");
global.js5 = decodeURIComponent("%3Cscript%20type%3D'text%2Fjavascript'%20language%3D'Javascript1.2'%3Evar%20table%3D'%3Ctable%20bgcolor%3D%23FFFFF%20border%3D0%20cellspacing%3D1%20cellpadding%3D3%3E%3Ctr%3E%3Cth%20bgcolor%3D%23336699%3E%3Cp%20align%3Dleft%3E%3Cfont%20size%3D-1%20face%3DArial%20color%3D%23FFFFFF%3E%3Ci%3EView%20results%20for%3A%20%26nbsp%3B%23orf%23%26nbsp%3B%26nbsp%3B%3Ca%20href%3Djavascript%3Avoid(0)%3B%20onclick%3DcClick()%3E%3Cfont%20color%3D%23FF0000%3EClose%3C%2Ffont%3E%3C%2Fa%3E%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fth%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Facidbact%2Fannotator.acgi%24genomapAnnot%40%40%23clone%23%40%3Fdefline%3D%23orf%23%26%23clone%23_gbnr_%26template%3Dgenomes%3Aacidbact%3A%23clone%23annot%3A%23clone%23%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3EHits%20in%20GenBank%20NR%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Facidbact%2Fannotator.acgi%24genomapAnnot%40%40%23clone%23%40%3Fdefline%3D%23orf%23%26%23clone%23_swiss_%26template%3Dgenomes%3Aacidbact%3A%23clone%23annot%3A%23clone%23%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3EHits%20in%20SWISSPROT%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Ca%20href%3D%2Fcgis%2Facidbact%2Fannotator.acgi%24genomapAnnot%40%40%23clone%23%40%3Fdefline%3D%23orf%23%26%23clone%23_fullgen_%26template%3Dgenomes%3Aacidbact%3A%23clone%23annot%3A%23clone%23%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3EHits%20in%20Full%20Genomes%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Facidbact%2Fannotator.acgi%24genomapAnnot%40%40%23clone%23%40%3Fdefline%3D%23orf%23%26%23clone%23_cog_%26template%3Dgenomes%3Aacidbact%3A%23clone%23annot%3A%23clone%23%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3EHits%20in%20KOG%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Facidbact%2Fannotator.acgi%24genomapAnnot%40%40%23clone%23%40%3Fdefline%3D%23orf%23%26%23clone%23_ipr_data_%26template%3Dgenomes%3Aacidbact%3A%23clone%23annot%3A%23clone%23%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3EInterProScan%20Data%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Facidbact%2Fannotator.acgi%24genomapAnnot%40%40%23clone%23%40%3Fdefline%3D%23orf%23%26%23clone%23_cdd_data_%26template%3Dgenomes%3Aacidbact%3A%23clone%23annot%3A%23clone%23%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3ECDD%20Data%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Facidbact%2Fannotator.acgi%24genomapAnnotAligned%40%40%23clone%23%40%3Fgene_to_go%3D%23orf%23%26go!gene_kexpliciterange%3D50000%26%23clone%23_dir%3Dfalse%26kexpliciteminnames%3D100000%26kexpliciteingenes%3D75000%26kexpliciteframe%3D6000%2520150%26genomes%3Dall%26template%3Dgenomes%3Aacidbact%3A%23clone%23annot%3A%23clone%23%26dispframe%3Dblast%26offset%3D0%26zoom_factor%3D2%26%23clone%23left_bound%3D1%26%23clone%23right_bound%3D50000%26popup%3D%26colorsk%3Dnr%20target%3Dextern%3E%20%3Cfont%20size%3D-1%20face%3DArial%3E%20%3Ci%3E%20%3Cb%3E%20Go%20to%20map%3C%2Fb%3E%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%23orf%23.gget_orf%20target%3Dextern%3E%20%3Cfont%20size%3D-1%20face%3DArial%3E%20%3Ci%3E%20Get%20Sequence%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Facidbact%2Fannotator.acgi%24genomapAnnot%40%40%23clone%23%40%3Fdefline%3D%23orf%23%26%23clone%23_gbXref_%26template%3Dgenomes%3Aacidbact%3A%23clone%23annot%3A%23clone%23%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3ECurrent%20Annotation%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3Ctr%3E%3Ctd%20bgcolor%3D%23CCCCFF%3E%3Cp%3E%3Ca%20href%3D%2Fcgis%2Facidbact%2Fannotator.acgi%24genomapAnnot%40%40%23clone%23%40%3Fdefline%3D%23orf%23%26%23clone%23_annotresub_%26template%3Dgenomes%3Aacidbact%3A%23clone%23annot%3A%23clone%23%20target%3Dextern%3E%3Cfont%20size%3D-1%20face%3DArial%3E%3Ci%3ERe-submit%20last%20annotation%3C%2Fi%3E%3C%2Ffont%3E%3C%2Fa%3E%3C%2Ftd%3E%3C%2Ftr%3E%3C%2Ftable%3E'%3Bfunction%20menu%20(x)%20%7Breg1%20%3D%20%2F%23orf%23%2Fg%3B%20reg2%20%3D%20%2F_%5B%5E%20_%5D%2B%24%2Fg%3Bcl%3Dx.replace%20(reg2%2C'')%3B%3Breg3%20%3D%2F%23clone%23%2Fg%20%3Bktable%20%3D%20table.replace(reg1%2Cx)%3Bktable%20%3D%20ktable.replace(reg3%2Ccl)%3B%20overlib(ktable%2CSTICKY%2CCLOSECLICK%2CVAUTO%2CHAUTO%2CFULLHTML)%3B%7D%3C%2Fscript%3E%3Cscript%20src%3D'%2Fgenomap%2Foverlib.js'%20type%3D'text%2Fjavascript'%20language%3D'Javascript1.2'%3E%3C%2Fscript%3E%3Cdiv%20id%3D'overDiv'%20style%3D'position%3Aabsolute%3B%20visibility%3Ahidden%3Bz-index%3A0%3B'%3E%3C%2Fdiv%3E");
global.DEBUG = params.DEBUG;
global.START=0;



    
 
var port = params.port; //sudo

var host = params.host; 


console.log("DEBUG status = "+global.DEBUG);

//var FORBIDDEN = '<HTML><HEAD><TITLE>Access Forbidden</TITLE></HEAD><body style="font:15px Arial, sans-serif"><H1>Access Denied</H1><P>Sorry, you have been denied access to this server or a file on this server.</BODY></HTML>';
var FORBIDDEN = decodeURIComponent('%3CHTML%3E%0A%3CHEAD%3E%0A%3Ctitle%3EAccess%20Denied%3C%2Ftitle%3E%0A%3Cstyle%3E%0A.fourOfour%0A%7B%0A%09%20color%3A%20red%3B%0A%09%20transform%3Arotate(-90deg)%3B%0A%09%20border-bottom%3A1px%20solid%20grey%3B%0A%7D%0A%3C%2Fstyle%3E%0A%3C%2FHEAD%3E%0A%3Cbody%20background%3D%22%2Fgraphics%2F2bckgrnd.gif%22%20style%3D%22font-family%3Aarial%22%3E%0A%20%3Cbr%3E%0A%3Ctable%20border%3D%220%22%20cellpadding%3D%2215%22%20cellspacing%3D%2210%22%20width%3D1000px%3E%0A%09%3Ctr%3E%0A%09%09%3Ctd%20%20class%3D%22fourOfour%22%20%3E%0A%09%09%3Cfont%20style%3Dfont-size%3A256px%3B%3E4%3C%2Ffont%3E%3Cfont%20style%3Dfont-size%3A126px%3B%3E0%3C%2Ffont%3E%3Cfont%20style%3D%22font-size%3A156px%3B%22%3E3%3C%2Ffont%3E%20%0A%09%09%3C%2Ftd%3E%0A%09%09%3Ctd%20style%3Dvertical-align%3Atop%20%3E%3Cbr%3E%0A%09%09%3Cfont%20style%3Dfont-size%3A32px%3Bfont-weight%3Anormal%20%3E%3Cb%3EForbidden%20%0A%09%09%3Cbr%3E%3Cfont%20size%3D5px%3ESorry%2C%20you%20have%20been%20denied%20access%20to%20this%20server%20or%20a%20file%20on%20this%20server.%20%3C%2Ffont%3E%3C%2Fb%3E%3Cspan%20style%3D%22font-size%3A12px%3Bcolor%3Ablue%3Bvertical-align%3A-170px%3B%22%20%3E%0A%09%09%3Cbr%3E%20%0A%09%09%20The%20status%20code%20was%3A%20403%20Forbidden%20%20%3Cbr%3E%3C%2Fspan%3E%3C%2Fdiv%3E%0A%20%09%09%3C%2Fspan%3E%0A%20%09%09%3C%2Ffont%3E%0A%09%09%3C%2Ftd%3E%0A%09%3C%2Ftr%3E%0A%20%20%3C%2Ftable%3E%0A%3C%2FBODY%3E%0A%3C%2FHTML%3E%0A');

var refresh = '<html><head><meta http-equiv="refresh" content="@delay;URL=@path"><title>Please wait</title></head><body></body></html>';

var mime = params.mime;

var graphics =params.graphics;

 
 

const output = fs.createWriteStream('/tmp/stdout.log');
const logger = new Console({ stdout: output});

 
function comprs ( ) {       
     child_process.exec('cat  /tmp/acces.log  | gzip -c9 >   /tmp/logs/'  );
}
// 
 
// app.use(morgan(':date[custom]\t:method\t:status\t:ra\t:res[file-size]\t:total-time[0]\t:url\t:user-agent',{ stream: logstream }));
//   morgan.token('host', function(req, res) {
//     return res.hostname;
// });
//   morgan.token('ra', function(req, res) {
//     let ip = req.ip ? req.ip :req.connection.remoteAddress;
//        if (ip)
//         return  ip.replace (/::ffff:/, "s");
//         else return "noIP";
// 
// });


 // not used with Basic autentification
 
// app.post('/login', function (req, res, next) {
//      let a =new Date(); 
//  
//   let realm = auth.get_realm_users (req.body.location,req);
//   if (!realm) throw('realm not found!');
// //   res.writeHead( 200,   {'WWW-Authenticate':'Basic', 'Content-Type':'text/plain'  });
// 
//   auth.authenticate(realm,req.body.username, req.body.password, function(err, user){
//     if (err) return next(err)
//     if (user) {
//         req.session.regenerate(function(){
//         req.session.user = user;
//         req.session.success = 'Authenticated as ' + user.name;
//        //  process.send({action:'store',pid:process.pid, sid:req.session.id , radd:req.socket.remoteAddress.replace(/::ffff:/, "s"), ruser:user, rrealm: user.realm});
//          //console.log("hd: "+req.headers.cookie.split(/sid=s%3A|\./)[2]+" "+req.session.id +" "+req.socket.remoteAddress.replace(/::ffff:/, "s")+" "+user.name+" "+realm);
//         res.set({'WWW-Authenticate':'Basic', 'Content-Type':'text/plain' }).redirect(req.body.location );
//          process.send({action:'store',session:req.sessionStore.sessions});
//            return;
//       });
//     } else {
//       req.session.error = '<font color=red>Authentication failed, please check your '
//         + ' username and password.</font>'
//         + ' <br>You are trying to access a restricted page at \"'+req.body.location+'\"<br>';
//       res.render('login',{
//       	"hiddenmessage":'<input type=hidden name=location  value=\"'+req.body.location+'\">',"message":req.session.error });
//        return;
//     }
//   });
// });


app.post('*', upload.any(), function (req, res) {  
     let a =new Date(); 
//console.log(process.pid+"\tPOST\t"+a.toLocaleString('fr-FR')+"\t"+req.socket.remoteAddress +"\t"+req.originalUrl+"\t"+JSON.stringify(req.body));

	if (!DEBUG) {
        let ok = auth.restrict(req,res);
           if (ok =='Forbidden')  {
         res.status(403).end(FORBIDDEN);
           return;
             }

       if (!ok) 
     	{
     		res.redirect('/login$'+req.path); 
     		return; } 
     		else if (req.path.match(/\/login/) && req.body.location && req.body.password) {
     		    res.redirect(req.body.location); 
     		    return; 
     		}
     	}	
    var file = path.join(HOME, req.path);
    var basename = path.posix.basename(file).split(/\$/);
    var sfx = path.extname(file).slice(1).split(/\$/)[0]; //suffix
    
        res.append('file-size', '');
        var buff='';
   try {
     switch (basename[0]) {
     
    case "Blast2Server.acgi":
//         res.status(200).end(blast.blast2server(req, HOME));


     buff=blast.blast2server(req, HOME);
      if (!buff) buff ='';
     if (!res.headersSent)  res.set('file-size', buff.toString().length);   
      res.status(200).end(buff);
        break;
        
    case "cogstuff":
//        res.status(200).end(commons.file_read(HOME+'/CGIs/cgidata/cogstuff'));
        buff=commons.file_read(HOME+'/CGIs/cgidata/cogstuff');
         if (!buff) buff ='';
           if (!res.headersSent)  res.set('file-size', buff.toString().length);   
          res.status(200).end(buff);
        break;

    case "annotator.acgi":
//         res.status(200).end(annot.annotator(basename[1],req,res) );
          buff =annot.annotator(basename[1],req,res) ;
           if (!buff) buff ='';
           if (!res.headersSent)  res.set('file-size', buff.toString().length);   
          res.status(200).end(buff);

         break;
    case "hcgenomap.acgi":
//         res.status(200).end(hcgenomap.hcgenomap(basename[1],req,res) );
          buff = hcgenomap.hcgenomap(basename[1],req,res) ;
           if (!buff) buff ='';
           if (!res.headersSent)  res.set('file-size', buff.toString().length);   
          res.status(200).end(buff);

    break;
    case "mulalbla.acgi" :
//        res.status(200).end(mulalbla.parseArgs(basename[1],req,res) );
      mulalbla.parseArgs(basename[1],req,res) ;
    break;
    case "hcbin.acgi":
           return hcbin.hcbin(req.headers.referer,req,res);
        break;
      case 'dra_ds.acgi':
      case 'DRA_DS.acgi':
      case 'annotator_3.acgi':
      case 'eco2co.acgi':
      case 'nakaseo.acgi':
//       res.status(200).end(annot3.annot(req.headers.referer,req,res) );
//           if (basename[0]=='nakaseo.acgi' && basename[1] == 'syntenizer') res.status(200).end( syntenizer.process (req));
         buff = annot3.annot(req.headers.referer,req,res);
          if (!buff) buff ='';
           if (!res.headersSent)  res.set('file-size', buff.toString().length);   
          res.status(200).end(buff);

      break;
      case 'annotator_2.acgi':
//       res.status(200).end(acgi_stuff("annotator_2.acgi$"+basename[1], req,res));
        buff =  acgi_stuff("annotator_2.acgi$"+basename[1], req,res);
         if (!buff) buff ='';
        if (!res.headersSent)  res.set('file-size', buff.toString().length);   
          res.status(200).end(buff);


      break;
    default:
        switch (sfx) {
        case 'blastfinished':
        case 'rpsfinished':
//             res.status(200).end(commons.file_read(req.url));
        buff = commons.file_read(req.url);
         if (!buff) buff ='';
            if (!res.headersSent)  res.set('file-size', buff.toString().length);   
          res.status(200).end(buff);
            break;
        default:
          let p = req.url.match(HOME)? req.url : file;
           if (!fs.existsSync(p)) {
       		 if (!res.headersSent) res.status(404);
               res.redirect('/Error.html');
          	break; 
          	}

//           res.status(200).end(commons.file_read(p)); 
       buff =commons.file_read(p);
        if (!buff) buff ='';
       if (!res.headersSent)  res.set('file-size', buff.toString().length);   
          res.status(200).end(buff);
            break;
        }
        break;
        return;
    }
    
     } catch(err) {
          console.log(err.stack);
     		res.status(520).end("!an error occured:\n"+err);
     	}
    return;
});
  
app.get('*', function (req, res) {
    let a = new Date();
// console.log(process.pid+"\tGET\t"+a.toLocaleString('fr-FR')+"\t"+req.socket.remoteAddress +"\t"+req.originalUrl+"\t"+JSON.stringify(req.body));

    try {

        var file = path.join(HOME, req.path);
        const ipAddress = req.socket.remoteAddress;
        var authorized =false;
        if (!DEBUG) {
            if (req.path.match(/login\$/)) {
                res.render('login', {
                    "hiddenmessage": '<input type=hidden name=location  value=\"' + req.url.split('$')[1] + '\">',
                    "message": "You are trying to access a restricted page at \"" + req.url.split('$')[1] + "\"<br>You must authenticate first"
                });
                return;
            }    
            
            
            var ok = auth.restrict(req, res);
            req.realm = ok[2];
            switch (ok[0]) {
            
            		case 'Forbidden':
            		res.status(403).end(FORBIDDEN);
                    return;
            		break;
            		
            		case 'ok':
            		authorized =true;
            		break;
            		
            		case 'realm':
            		res.set('WWW-Authenticate', 'Basic realm="'+ok[1]+'"');
//            		authorized =true;

            		 if (req.protocol=='http') {
            		   res.redirect(301, `https:${req.headers.host}${req.url}`);
             		 } else 
                     res.status(401).send('Authentication required for '+`https:${req.headers.host}${req.url}`);
                                 		
            		break; 
            		
            		default:
            		 let authenticated = auth.simple_authenticate (ok);
					 if (authenticated) {
						let now = Date.now();
						let name = ok[0];
						let realm = ok[2];
						let pass = ok[1];

						if (!localSESSION[name]) { //no session 
							localSESSION[name] = {};
							localSESSION[name][realm] = {
								'pass': pass,
								'ts': now
							};
							process.send({
								action: 'store',
								session: localSESSION
							});
						} else if (!localSESSION[name][realm]) {
							localSESSION[name][realm] = {
								'pass': pass,
								'ts': now
							}
							process.send({
								action: 'store',
								session: localSESSION
							});
						} else {
							if (localSESSION[name][realm] && localSESSION[name][realm].pass == pass && localSESSION[name][realm].ts > 0) {
								localSESSION[name][realm].ts = now // refresh access time ?
								process.send({
									action: 'store',
									session: localSESSION
								});
								authorized = true;
								break;
							} else if (localSESSION[name][realm] && localSESSION[name][realm].pass == pass && localSESSION[name][realm].ts == 0) {
								localSESSION[name][realm].ts = now;
								process.send({
									action: 'store',
									session: localSESSION
								});
								authorized = true;
							} else {
								console.log("timeout for : " + req.realm);
								//delete localSESSION[ name][realm];
								localSESSION[name][realm].ts = 0;
								process.send({
									action: 'store',
									session: localSESSION
								});
								res.set('WWW-Authenticate', 'Basic realm="' + req.realm + '"');
								res.status(401).send('Authentication required due to timeout.');
								break;
							}
						}

					} else {
                      // wrong pass or/ uid
						res.set('WWW-Authenticate', 'Basic realm="'+req.realm+'"');
						res.status(401).send('Authentication failed for '+`https:${req.headers.host}${req.url}`+'<br> Please reload the page ');
						break;
                     }
                    authorized =true;
             		break;
            
            }
        } else authorized =true;
        
        if (!authorized ) {console.log("NOT AUTH"); return} 
        var basename = path.posix.basename(file);


        var sfx = path.extname(file).slice(1).split(/\$/)[0]; //suffix
        var type = mime[sfx] || 'text/html';
        if (!DEBUG) {
            let noCache = (req.headers['cache-control'] && req.headers['cache-control'].match(/no-cache|no-store|must-revalidate/i)) != null;
            if (!noCache && !req.url.match(/_ready|_IPRSCAN_/)) { // cache-control : no-cache in  headers
                let val = cache.get(req.url);
                if (val != undefined) {
                    //        console.log("CACHE: "+req.url);
                    if (!res.headersSent) {
                            res.set({
                             'Content-Type': type,
                             'file-size': val.toString().length
                             }
                            )
//                          res.set('Content-Type', type);
//                     		res.set('file-size', val.toString().length);
                    		res.status(200).end(val);
                    		}
                    return;
                }
            } else console.log('noCache');

        }
        if (!res.headersSent) res.append('file-size', '');
        switch (sfx) {
        case 'dra_ds':
        case 'gget_orf':
        case 'revold_orf':
        case 'eco2co_orf':
        case 'nkso':
        case 'fget_orf':
            var select = req.url.split(/\?/)[1];

            buff = commons.Get_orf(basename, select, req);
            if (!buff) buff = '';
            cache.set(req.url, buff);
            if (!res.headersSent) res.set('file-size', buff.toString().length);
            res.end(buff);
            return '';
            break;
        case 'annotfinished':
            buff = commons.Get_orf(basename, req.path, req);
            if (!buff) buff = '';
            cache.set(req.url, buff);
            if (!res.headersSent) res.set('file-size', buff.toString().length);
            res.end(buff);
            return '';
            break;
        case 'sget_orf':
            res_end(res, 'sget_orf')
            return '';
            break;
        case 'acgi':
            buff = acgi_stuff(basename, req, res);
            if (!buff) buff = '';
            cache.set(req.url, buff);
            if (!res.headersSent) res.set('file-size', buff.toString().length);
            res.status(200).end(buff);
            return '';
            break;
        case 'html':
            if (file.match(/\$/)) file = file.split(/\$/)[0];
            break;
        case 'xlsx':
        case 'xls':
        case 'gz':
        case 'zip':
        case 'ZIP':
        case 'anl':
        case 'Z':
        case 'hqx':
        case 'sit':
            //      case 'pdf':
            //      case 'PDF':
            if (!fs.existsSync(file)) {
                if (!res.headersSent) res.status(404);
                res.redirect('/Error.html');
                return;
            }
            res.download(file);
            return "";
            break;
        case 'map':
            buff = commons.get_map(file, req);
            res.redirect(buff);
            return "";
            break;
        default:
            if (basename.match(/ceilidh.cgi/i)){
              res.end("<html><head><title>closed</title></head><body>Kluyveromyces lactis Discussions / Forum is closed<br> You can take a peek in the archive page : <a href=/genomes/r_Klactis/r_klact_forum/r_klact_forum.archive.html>here</a></body></html>");
             return;
           }
            break;

        }
        if (!fs.existsSync(file)) {
            if (!res.headersSent) res.status(404);
            res.redirect( '/Error.html');
             return;
        }

        var stat = fs.lstatSync(file);

        if (file.length == file.lastIndexOf(path.sep) + 1) {
            return get_dir(req, res); // directory content
            return;
        }


        var buff = [];
        var s = fs.createReadStream(file);


        s.on('open', function () {
           if (!res.headersSent) res.set('Content-Type', type);
            if (sfx in graphics) s.pipe(res);


        });
        s.on('data', function (chunk) {
            //         if (! (sfx in graphics)) buff += chunk;
            //          buff += chunk;
            buff.push(chunk);
            if (!res.headersSent) res.set('file-size', buff.toString().length);
        });

        s.on('end', function () {
            if (! (sfx in graphics)) {
                buff = Buffer.concat(buff);
                buff = buff.toString();
                var virtual = [];
                if ((virtual = buff.match(/<!-- *#include +virtual="([^<>]+)" *-->/g))) {
                    for (var i = 0; i < virtual.length; i++) {
                        var f = virtual[i].replace(/<!-- *#include +virtual="([^<>]+)" *-->/, "$1");
                        if (f[0] == "/") f = HOME + f;
                        else f = path.dirname(s.path) + "/" + f;
                        var vf = commons.file_read(f);
                        buff = buff.replace(virtual[i], vf);
                    }
                }

                if ((virtual = buff.match(/<!-- *#flastmod virtual="([^<>]+)" *-->/g))) {
                    buff = buff.replace(virtual[0], stat.mtime.toString().replace(/ GMT.+/, ""));
                }


                let r = cache.set(req.url, buff);

                res.end(buff);
            }

            else {
                buff = Buffer.concat(buff);
                let r = cache.set(req.url, buff); //buff is here
                //        console.log(req.url+" "+sfx + " cached "+r) ;
                //           commons.myLog(req,res );
            }
        });


        s.on('error', function () {
            res.set('Content-Type', 'text/plain');
            //res.status(404).end('');
            if (!res.headersSent) res.status(404);
            res.redirect('/Error.html');

        });
    } catch(err) {
        console.log(err.stack);
        if (!res.headersSent) res.status(404);
        res.redirect('/Error.html');

        //     	res.status(200).end("!an error occured:\n"+err.path.replace(HOME,""));
    }
});

  var server = http.createServer(  app).listen(80,() => {
   console.log('Listening on http://'+host+':80/');
 });


server.keepAliveTimeout = params.keepAliveTimeout;
server.headersTimeout = params.headersTimeout;

// https


const options = {
  key: fs.readFileSync(params.key, 'utf8'),
  cert: fs.readFileSync(params.certificate, 'utf8')
};

//console.log(options.key+"\n\n\n"+options.cert);

  var serversecure = https.createServer(options, app).listen(443,() => {
   console.log('Listening on https://'+host+':443/');
 });
serversecure.keepAliveTimeout = params.keepAliveTimeout;
serversecure.headersTimeout = params.headersTimeout;

//


function get_dir(req, res) {
    var path = req.path;

    var defaults =   ['index.html', 'default.html', 'index.htm', 'default.htm'];
    for (let i in defaults) {
        if (file_exists(HOME + "/" + path + defaults[i])) {
        	res.status(200).redirect(path + defaults[i]);
        return;
        }
    }
    if (file_exists(HOME + "/" + path + ".message")) {
        let files = fs.readdirSync(HOME + "/" + path);
        let out = '';
        let message = '';
        files.forEach(file =>{
            if (file[0] != '.') {
                let stat = fs.lstatSync(HOME + "/" + path + file);
                let type = stat.isDirectory();
                out += "<tr><td><a href=" + path + file + (type ? '/' : '') + ">" + (file + (type ? '/' : '')) + "</a></td><td>" + Math.round((stat.size / 1024)) + "k</td><td>" + (type ? 'Directory' : 'Document') + "</td><td>" + stat.mtime.toString().replace(/ GMT\+.+/g, "") + "</td></tr>\n";
            }
            if (file == '.message') {
                let m = commons.file_read(HOME + "/" + path + file).toString();
                if (m) message = '<br>' + m + '<hr><br>';
            }

        })
        res.status(200).end("<html><head><title>Directory</title><body><pre><h2>Directory listing:</h2>" + path + "<hr>" + message + "<table width=100%>\
  <tr><td>Name</td><td>Size</td><td>Kind</td><td>Last Modified</td></tr><tr><td colspan=4><hr></td></tr>\n" + out + "</table><\/pre><\/body><\/html>");
        return;

    }
//     res.status(403).end("Forbidden");
      res.status(403).redirect("/NoAccess.html"); 
      }
 
function acgi_stuff(basename, req, res) {
     var t = req.url.split(/[\$\?]/);
    var search_arg = t[2];
    var query = t[1];
    if (query =='s_o_a') {
   //  var select = req.url.split(/\?/)[1];
        return hcbin.getorf(search_arg,req,res);
        
    }
    var acgi = basename.split(/\$/)[0];
    switch (acgi) {
    case 'hcgenomap.acgi':
        switch (query) {
        case 'genomapAligned@@pab':
        return hcgenomap.hcgenomap(basename,req,res);
        break;
        case 'getmetadata':
            return METADATA;
            break;
        case 'genoseq':
            return commons.getgenoseq(search_arg);
            break;
        case "fget_orf":
            var db='genomap';
            if (req.headers.referer && req.headers.referer.match(/dra_ds/i)) db='dra_wgs_ds';
            else if (req.headers.referer && req.headers.referer.match(/VAMP_/)) db='vampirococcus'; 
             else if (req.headers.referer && (req.headers.referer.match(/revoldeep/i) || req.headers.referer.match(/revold_orf/i))) db='evoldeep'; 
            else if (req.headers.referer && req.headers.referer.match(/bphag/i)) return annot.ext_get_t5_repeat(search_arg,req, res);
             if (req.headers.referer && req.headers.referer.match(/eco2co/i)) {
             				db='aq_virome';
             				if (search_arg && search_arg.replace(/sequence=([^&]+)&.+/i,"$1").match(/^v[BSW][S0-9]+_/)) db='aq_vFee';
             				else if (search_arg && search_arg.replace(/sequence=([^&]+)&.+/i,"$1").match(/^pmoFee|^pmoAQ/i))  db='eco2co';
             			}
             	else if (search_arg && search_arg.replace(/sequence=([^&]+)&.+/i,"$1").match(/^pmoFee|^pmoAQ/i))  db='eco2co'
             if (db =='') return "<html><head><title>not found</title></head><body>Impossible to determine element origin </body></html>";
            return hcgenomap.fget_orf(t, '',db);
            break;
        case "genomapOrfSynch":
           return hcgenomap.inlinemap(search_arg,req,res);
        break;

        default:
            break;
        }
        break;
    case "Blast2Server.acgi":
        switch (query) {
        case "q_ready":
            return blast.processquery(req, HOME, t, res);
            break;
        default:
            return blast.blast2server(req, HOME, t);
            break;
        }
        break;
    case "Multalin.acgi":
        return mulalbla.multalin(req, HOME, t, res);
        break;
    case "mulalbla.acgi":
         switch (query) {
        case "iprscan":
            return mulalbla.getiprjob(req, HOME, t, res);
            break;
        default:
            return  hcgenomap.hcgenomap('',req,res) ;
            break;
        }
    break;
    case "annotator.acgi":
    return annot.annotator(query.split(/@/)[0],req,res);
    break;
    case "hcbin.acgi":
    return hcbin.hcbin(query,req,res);
    break;
    case 'DRA_DS.acgi':
    case 'dra_ds.acgi':
    case 'annotator_2.acgi':
    case 'annotator_3.acgi':
    case 'eco2co.acgi':
    case 'nakaseo.acgi':
    return annot3.annot(query.split(/@+/)[0],req, res) ;
    break;
    default:
        break;
    }

}

    function file_exists(path) {
        var fs = require('fs');
        return fs.existsSync(path);
    }


function res_end() {
 let res =arguments[0];
 let f =arguments[1];
 let a =  [];
 let req = arguments[arguments.length-1];
 for (let i =2; i < arguments.length; i++) a.push( arguments[i]);
   let buff =f(...a);
   cache.set(req.url,buff);
      res.end( buff ) ;
       return;
}


  // Workers can share any TCP connection
  // In this case it is an HTTP server
//   app.listen(8000, host, function () {
//     console.log('Listening on http://'+host+':' + 8000 + '/');
// });
  console.log(`Worker ${process.pid} started `);
  }


 //init_data();

function _ori_init_data(_now) {
      if (METADATA != '') return;
    //var _now = Date.now();
    var comm = "mysql -h" + SQLSERV + " -u" + SQLUSER + " -p" + SQLPASS + " --max_allowed_packet=2G -BN -e ' use genomap;set group_concat_max_len=1000000;create temporary table t select mnem,db_name,legend,lineage,cluster,tag,glen,topo,gi,ref,origin,taxon from metadata where ref != \"demoted\";  select concat_ws(\"@\",@db:=db_name,replace(legend,char(39),\"\"), replace(lineage,char(39),\"\")  , if(cluster =\"\",\"\",cluster) , (select group_concat(concat_ws(\"***\",mnem,tag,tag,glen,topo,gi, substring_index(ref,\".\",1), replace(origin,char(39),\"\"))  separator \"xxx\")) ) from t   group by db_name order by binary(origin) ;'  > /tmp/metadata." + _now;

    var res = child_process.exec(comm, (error, stdout, stderr) =>{
        if (error) {
            console.error('exec error: ' + error);
            return;
        }
        METADATA = commons.file_read('/tmp/metadata.' + _now).toString();

        console.log("metadata length : " + METADATA.length);
         commons.exec("rm  /tmp/metadata." + _now);
    });
    console.log(cache.getStats());
    setInterval(function () { 
        var comm = '';  
			for (let i =0; i<cleanUpdirs.length ;i++) {
			comm += 'find ' + HOME + cleanUpdirs[i] + ' -name "*" -not -name ".*"  -d -exec  rm -r "{}/" \\; \nmkdir '+ HOME + cleanUpdirs[i]+'\n' ;
			comm += 'find /tmp/ -regex ".*[0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9].*"  -not -name "metadata.*"   -delete\n ';
			comm += 'find /tmp/ -name "[a-f0-9][a-f0-9][a-f0-9][a-f0-9][a-f0-9][a-f0-9][a-f0-9][a-f0-9][a-f0-9]*" -not -name "metadata.*"   -delete\n ';
			}  
			 child_process.exec(comm, "");
			 console.log("cleanUpdirs "+ Date());
             console.log(cache.getStats());
//       console.log(comm);
 
		}, params.cleanUpinterval);
    return;

}

function initPrime () {
//       try {commons.exec("rm  /tmp/_metadata_");} catch (err) {}
   var _now =Date.now();
   var comm = "mysql -h" + SQLSERV + " -u" + SQLUSER + " -p" + SQLPASS + " --max_allowed_packet=2G -BN -e ' use genomap;set group_concat_max_len=1000000;create temporary table t select mnem,db_name,legend,lineage,cluster,tag,glen,topo,gi,ref,origin,taxon from metadata where ref != \"demoted\";  select concat_ws(\"@\",@db:=db_name,replace(legend,char(39),\"\"), replace(lineage,char(39),\"\")  , if(cluster =\"\",\"\",cluster) , (select group_concat(concat_ws(\"***\",mnem,tag,tag,glen,topo,gi, substring_index(ref,\".\",1), replace(origin,char(39),\"\"))  separator \"xxx\")) ) from t group by db_name order by binary(origin) ;'  > /tmp/@"+_now+" && mv /tmp/@"+_now+" /tmp/_metadata_"+_now ;

    var res = child_process.exec(comm, (error, stdout, stderr) =>{
        if (error) {
            console.error('exec error: ' + error);
            return;
        }
        
        METADATA = commons.file_read("/tmp/_metadata_"+_now).toString();
        if (METADATA.match(/An error occured while reading file :/) )  return ; // do not update metadata if unsuccessful
        console.log("metadata length : " + METADATA.length);
        cluster_workers_alert (cluster, 'METADATA',METADATA);
//        for (const id in cluster.workers) {
// 	// Here we notify each worker of the updated value
// 	   cluster.workers[id].send({
// 	  action: 'METADATA',
// 	  value: METADATA
// 	});}
        
//         METADATA = commons.file_read('/tmp/_metadata_.' + _now).toString();
// 
//         console.log("metadata length : " + METADATA.length);
//          commons.exec("rm  /tmp/metadata." + _now);
    });

    init_data( );
}


function  init_data(_now) {
     //if (METADATA != '') return;
   
//       getFile('/tmp/_metadata_',  3000) ;
   var cleanUpdirs =params.cleanUpdirs;
      console.log(cache.getStats());
    setInterval(function () { 
        var comm = '';  
			for (let i =0; i<cleanUpdirs.length ;i++) {
			comm += 'find ' + HOME + cleanUpdirs[i] + ' -name "*" -not -name ".*"  -d -exec  rm -r "{}/" \\; \nmkdir '+ HOME + cleanUpdirs[i]+'\n' ;
			comm += 'find /tmp/ -regex ".*[0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9].*"  -not -name "metadata.*"   -delete\n ';
			comm += 'find /tmp/ -name "[a-f0-9][a-f0-9][a-f0-9][a-f0-9][a-f0-9][a-f0-9][a-f0-9][a-f0-9][a-f0-9]*" -not -name "metadata.*"   -delete\n ';
			comm += 'find '+HOME+'/logs/ -depth 1 -name "*-secureLog.log.gz"  -exec sh -c  \'mv -f {} '+HOME+'/logs/archived_logs/\' \\; \n ';
			}  
			 child_process.exec(comm, "");
			 console.log("cleanUpdirs "+ Date());
             console.log(cache.getStats());
//       console.log(comm);
 
		}, params.cleanUpinterval); 
    return;

}
function getFile(path, timeout ) {
   
    const intervalObj = setInterval(function() {

        const file = path;
        const fileExists = fs.existsSync(file);

        if (fileExists) {
           METADATA = commons.file_read(path).toString();
           console.log("metadata length : " + METADATA.length);
            clearInterval(intervalObj);
            return  true;
        }
    }, timeout);
    return false;
};


function cluster_workers_alert (cluster, action,value) {
 
 for (const id in cluster.workers) {
	// Here we notify each worker of the updated value
	cluster.workers[id].send({
	  action: action,
	  value: value
	});}
}
