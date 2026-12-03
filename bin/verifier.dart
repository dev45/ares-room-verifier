// Verificador de salas Ares por UDP (rastreo al estilo de cb0t).
//
// Protocolo (sacado de ChannelListPanel.cs / ChannelListItem.cs de cb0t):
//   Petición : 1 byte  -> 0x02
//   Respuesta: 0x03, UInt16 puerto, UInt16 usuarios, string nombre,
//              string topic, byte idioma, string versión, byte N,
//              N x (4 bytes IP + UInt16 puerto)      <- salas vecinas
//   Los UInt16 son little-endian; "string" = UInt16 longitud + UTF-8.
//
// Flujo:
//   1. Lee las salas conocidas de Firebase (+ seeds.txt).
//   2. Les manda el datagrama y espera respuestas.
//   3. Sigue las salas vecinas que anuncian las respuestas (rastreo).
//   4. Actualiza en Firebase las que respondieron.
//
// Las salas que NO responden por UDP no se tocan ni se borran (pueden
// tener el UDP cerrado y seguir funcionando por TCP).

import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:http/http.dart' as http;

const _fbBase = 'https://aressalasalf-default-rtdb.firebaseio.com';
const _probeWait = Duration(seconds: 5);
const _maxRounds = 4;
const _maxTargets = 500;

/// Tabla de idiomas de RoomLanguage.cs de cb0t.
const _langs = <int, String>{
  10: 'English',
  11: 'Arabic',
  12: 'Chinese',
  14: 'Czech',
  15: 'Danish',
  16: 'Dutch',
  17: 'Japanese',
  19: 'Kirghiz',
  20: 'Polish',
  21: 'Portuguese',
  22: 'Slovak',
  23: 'Spanish',
  25: 'Swedish',
  26: 'Turkish',
  27: 'Finnish',
  28: 'French',
  29: 'German',
  30: 'Italian',
  31: 'Russian',
};

class RoomReply {
  final String ip;
  final int port;
  final int users;
  final String name;
  final String topic;
  final int lang;
  final String version;
  final List<(String, int)> neighbors;

  RoomReply({
    required this.ip,
    required this.port,
    required this.users,
    required this.name,
    required this.topic,
    required this.lang,
    required this.version,
    required this.neighbors,
  });

  String get key => '$ip:$port';
}

/// Devuelve null si el datagrama no es una respuesta válida.
RoomReply? parseReply(String fromIp, Uint8List d) {
  if (d.isEmpty || d[0] != 3) return null;
  try {
    final bd = ByteData.sublistView(d);
    var p = 1;

    int u16() {
      final v = bd.getUint16(p, Endian.little);
      p += 2;
      return v;
    }

    String str() {
      final len = u16();
      final s = utf8.decode(d.sublist(p, p + len), allowMalformed: true);
      p += len;
      return s;
    }

    final port = u16();
    final users = u16();
    final name = str();
    final topic = str();
    final lang = d[p++];
    final version = str();
    final count = d[p++];

    final neighbors = <(String, int)>[];
    for (var i = 0; i < count; i++) {
      final ip = '${d[p]}.${d[p + 1]}.${d[p + 2]}.${d[p + 3]}';
      p += 4;
      neighbors.add((ip, u16()));
    }

    return RoomReply(
      ip: fromIp,
      port: port,
      users: users,
      name: name,
      topic: topic,
      lang: lang,
      version: version,
      neighbors: neighbors,
    );
  } catch (_) {
    return null;
  }
}

bool _isPublic(String ip, int port) {
  if (port <= 0 || port > 65535) return false;
  final p = ip.split('.').map(int.tryParse).toList();
  if (p.length != 4 || p.any((x) => x == null)) return false;
  final a = p[0]!, b = p[1]!;
  if (a == 0 || a == 10 || a == 127 || a >= 224) return false;
  if (a == 169 && b == 254) return false;
  if (a == 172 && b >= 16 && b <= 31) return false;
  if (a == 192 && b == 168) return false;
  return true;
}

String get _auth {
  final s = Platform.environment['FIREBASE_SECRET'];
  return (s == null || s.isEmpty) ? '' : '?auth=$s';
}

Future<Map<String, dynamic>> _getMap(String path) async {
  try {
    final r = await http.get(Uri.parse('$_fbBase/$path.json$_auth'));
    if (r.statusCode != 200) return {};
    final d = jsonDecode(r.body);
    return d is Map<String, dynamic> ? d : {};
  } catch (_) {
    return {};
  }
}

/// Manda el datagrama a todos los destinos y junta las respuestas.
Future<Map<String, RoomReply>> _probe(Set<String> targets) async {
  final sock = await RawDatagramSocket.bind(InternetAddress.anyIPv4, 0);
  final replies = <String, RoomReply>{};

  sock.listen((e) {
    if (e != RawSocketEvent.read) return;
    for (var d = sock.receive(); d != null; d = sock.receive()) {
      final r = parseReply(d.address.address, d.data);
      if (r != null) replies[r.key] = r;
    }
  });

  for (final t in targets) {
    final i = t.lastIndexOf(':');
    final ip = t.substring(0, i);
    final port = int.parse(t.substring(i + 1));
    try {
      sock.send([2], InternetAddress(ip), port);
    } catch (_) {}
    await Future.delayed(const Duration(milliseconds: 20));
  }

  await Future.delayed(_probeWait);
  sock.close();
  return replies;
}

Future<void> _save(RoomReply r, Map<String, dynamic>? old) async {
  final nombre =
      r.name.isNotEmpty ? r.name : ((old?['nombre'] as String?) ?? '');
  if (nombre.isEmpty) return;

  final id = 'sala_${r.ip.replaceAll('.', '_')}_${r.port}';
  final body = {
    'nombre': nombre,
    'ip': r.ip,
    'puerto': r.port,
    'topic': r.topic,
    'usuarios': r.users,
    'verserv': r.version,
    'idioma': _langs[r.lang] ?? (old?['idioma'] ?? 'Unknown'),
    'hashlink':
        (old?['hashlink'] as String?) ?? 'arlnk://Chatroom:${r.ip}:${r.port}|$nombre',
    'lastUpdate': DateTime.now().millisecondsSinceEpoch,
  };

  // PATCH = mezcla con lo que ya existía en vez de reemplazarlo.
  await http.patch(
    Uri.parse('$_fbBase/salas_ares/latest/$id.json$_auth'),
    body: jsonEncode(body),
    headers: {'Content-Type': 'application/json'},
  );
}

Future<void> main() async {
  // 1. Salas conocidas.
  final known = <String, Map<String, dynamic>>{};
  for (final path in ['salas_ares/latest', 'salas_manuales']) {
    final m = await _getMap(path);
    for (final v in m.values) {
      if (v is Map<String, dynamic>) {
        final ip = v['ip'];
        final port = v['puerto'];
        if (ip is String && port is int && _isPublic(ip, port)) {
          known['$ip:$port'] = v;
        }
      }
    }
  }

  final seedFile = File('seeds.txt');
  if (seedFile.existsSync()) {
    for (final line in seedFile.readAsLinesSync()) {
      final t = line.trim();
      if (t.isEmpty || t.startsWith('#')) continue;
      known.putIfAbsent(t, () => {});
    }
  }
  print('Salas conocidas: ${known.length}');

  // 2 y 3. Sondeo con rastreo de vecinas.
  final probed = <String>{};
  final alive = <String, RoomReply>{};
  var queue = known.keys.toSet();

  for (var round = 1; round <= _maxRounds; round++) {
    final room = _maxTargets - probed.length;
    if (room <= 0) break;
    final targets = queue.difference(probed).take(room).toSet();
    if (targets.isEmpty) break;

    probed.addAll(targets);
    final res = await _probe(targets);
    alive.addAll(res);
    print('Ronda $round: ${targets.length} sondeadas, ${res.length} respondieron');

    queue = {};
    for (final r in res.values) {
      for (final n in r.neighbors) {
        if (_isPublic(n.$1, n.$2)) queue.add('${n.$1}:${n.$2}');
      }
    }
  }

  // 4. Guardar las que respondieron.
  var saved = 0;
  for (final r in alive.values) {
    try {
      await _save(r, known[r.key]);
      saved++;
    } catch (e) {
      print('Error guardando ${r.key}: $e');
    }
  }

    final silentKeys =
      known.keys.where((k) => !alive.containsKey(k)).toList()..sort();
  final fresh = alive.keys.where((k) => !known.containsKey(k)).length;

  print('Respondieron: ${alive.length} (nuevas: $fresh) | guardadas: $saved');
  print('Conocidas sin respuesta UDP: ${silentKeys.length} (no se tocan)');
  for (final k in silentKeys) {
    print('  sin UDP: $k  ${known[k]?['nombre'] ?? ''}');
  }
}
