"""Сеть Mina: адрес, подпись перевода и отправка через GraphQL ноды.

Кривая Pallas, подпись Шнорра с хэшем Poseidon («legacy»-параметры — ими подписываются обычные переводы).
Сверено с официальной библиотекой mina-signer: адреса и подписи совпадают байт в байт.
1 MINA = 10^9 нано. Новый кошелёк сеть открывает за 1 MINA — вычитает из первого прихода, один раз.
"""
import asyncio
import hashlib
import time

import aiohttp

P = 0x40000000000000000000000000000000224698fc094cf91b992d30ed00000001
Q = 0x40000000000000000000000000000000224698fc0994a8dd8c46eb2100000001
G = (1, 0x1b74b5a30a12937c53dfa9f06378ee548f655bd4333d477119cf7a23caed2abb)
B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
FEE = 50_000_000            # 0.05 MINA (~0.2 цента): обычная комиссия в блоках — 0.01–0.02
NO_EXPIRY = 4294967295
WAIT_SEC = 45 * 60          # блок выходит в среднем раз в 4 минуты, бывают перерывы до 20

_RC = (  # начальная прибавка и 63 круга
    "02f9dadabbc991f8d691dc62fea5f8ae37b76efe5169a9b0cc92a4820ccb53781783bec6c3570a733c43953d9584b229a9737a3629f1d0dab0b78665580b88e5"
    "28c01df6666b04196cf02af0390756bba8ecfe80106e3f56377ead8957340c7b0cd102badb124ebe9c7358494bd7fa35928b7c0954bbf25f00f95df0a63992b4"
    "020f1731eef7b4190a40dacf31757cc39bd16733e18d5f624741757bfd7a51d51e3339ede4ca0304d2fdadf84d097d0bdd370e0aeaa49d68db98fde08cdbdf52"
    "0d6f067838fca70a3a82d8f7ed72345b0d88d592e2ed2aa03fdeb28371bdad603fb917be23bf82c2ba391b81704ee5a7aae2a9a7e8a75d4b5678f03b729c756f"
    "33c766ac8e43ad4f0001fe8aa2165058d1015a3bed8b2cf657a0d21951ec69951e6870fd342783ff94d630d4ae7abe1b7c989b533d123fe0290a2fe9afa8b58d"
    "31841af166bee119a8ebe61e079a2b962ce00c71e02694847a61118c8634e0da1ce218cbe1cd33d3bd3802dde999d1fb33b3806b1b222d1f488e655616f6d5af"
    "333772c14246fd782e07478d2cc23cdd5d9d66103377c00176a8f536b6c1d1aa0425e6a47af44e68352c070ac03c82e97758630e9376e9207e85bcf2bc461920"
    "38433342a831c71d9604a5f04595308a32f0ed60c76f3d8fb75fb677a32b6eb604c793fc2c4db319f2565881f0eefbdede66ef0b0d314f953e87306310543211"
    "2a5c181209489bf91a447f187729b2f144ceb9b825ef2f8ad979128f18ad105e36e4781a629fcfe8489dbf28f6a7526a7fe5640fbec1b3cf5f155ae760f26f41"
    "2348bed14360723e8c643fd1f022ce150fb349e2a5db5f62fbc09705713e554711b371d0f4a9d4dc688ee6b43d5ed6258a137aa16ac4e190f4aea30516d13d5a"
    "298d37b85dec2b7d548877975b2de198327e9734bdcdca9a1bd2657121fb8ebb2ae8b1483af5eb5c754ad6a519b214ce67c772ad7537dbd60717492056421f43"
    "1e3050261e80372fa5830b0a6f119cf3c4e4ddaa8f585310a0c488d850d653bf1f28f3d4242e8dfe21201b6f28daacb1d9159cbdbe2a26e618ca349999de7c5d"
    "1d469a8eeeb675773d9e9164c94aeda355681fcacd87bd25fb688d816dd5023438d6ecd101eb008bc3d94b9f840c68f5c911877303f084f0f72a04d51fae0ead"
    "3b65f8d1d63bd4c211e9658aeb909873d074df4bf8bb8b11cdbcb92e172657cd34cf76f034657b1fa7c83b6c8aaa9e65466aaee1cad433d7c09a5c7361c89109"
    "2542cd1460d869400226d2d6c126a4812404cc7e007a73859dddc6fc2e19c1e828c7560c1ec842179268bcf3813f4f4be05fa6e600bbfb6daed5b862358205ed"
    "255b3e6138146a37f70cb9f8f4ce44ba6d7eb08f0994a537ea6ff6b84152583f34b63eb174ec334dae32417f5cc272f2171665e32d323f6a58ba7690ac57cc28"
    "35e0c2b608547ab67f05ecd61f1aeaeac0139fffe734fa073c33ea087d1e1fbb38115c9f35b03dcc031a30d9bc4b1ff93830d9e1edded022e05d843a2f0347e6"
    "03494b3eea9bd5533003b3e59a455f353b5ece83e79134033a22580a05685b5c293d819ac238e2333c064a816955cfcbf3d557a817785c513349eb03c721b76e"
    "29bcabb23f2d09b8475b951f5ba2bb338dae11940b0557718b63c45e6c1ec9ca00652648b3548800e4c4e9a5be98e2027130f83c2b57e3f1eea2ee0429453090"
    "12877b538224e235d91d77661f9e0c73d3d67367852769268b6e7933e7539118093c115bb0f28811a7a11c041ef5847f4ec11dd787457ffe9716b2a996da3d6c"
    "2434aedf500ce5314cce60f7d540710160341ed7fe8faab2fcd2deef687318291291b3e81b69a2d7eb1b566e4e22a28b2a8aae13dc9b6fd50c14ca47897a905f"
    "222013376f6283e3e633f6969ea07641d57e7dee499ac3e881ee4e14d142449909067a146776a12055d073e0328ae1d483a4c00d89cc10d80bdc2d6755f4d889"
    "3a40dc2198f80b690ff1679bb0538c75b3d718a0283920ce8d39f12d9cfa27ab1576532889a8dd5dd7bc42845f08f63bacfb53d4081838742b154be87b00b934"
    "3db4ef72bd8bd58506ed2e6770520bfc133b53d095eaf820e4668528931de9ec2d1e1687b8b93e398a98051141607f1692c706d702670019ebdd2b72247ad9ba"
    "323e9676d56bd57906a49e8f64296b16a5ab57587c1092bd4f3d9fbc48d5bdaa1b8309450bc4500389bfc6f736af1478d3a1eac53dce59473d7e682ed25758af"
    "3beb7f00630155ff39e5314babba6ab06ffdaa786b7add69e9895791b9055bb71fe58500a9141b81fdacedf9fc56a9db74ad3e4b5acf78bf8f01cd70440f3cad"
    "32aad1dc3e6fe3bcac504e2c1fd1b1d5d67ccc4453494595ab54eddc3675b96807a380f595acad204ea45f406877315ed504c78044c18c0f867c0e50ca1721cd"
    "09fa52f7acb1009c154114747411f2ef0948b5a7b2ba9fc747bffb9766ba85892835d3ee4caa0b46514ec41c9f2196f5fdae2c68c47710a41f6efd68869c376b"
    "14e2d97c0abb872d8efe475c9ccbdc09694767919087a59d46b5a226ca29b93a0722e1113d90324e06820ff86dc1280d743f2a8288a18b30b26af75f1333e086"
    "20b78ceb6e0df0292c43cde8d53df0bc20c7c7fc6a66fdbd3f54d8dce2ba839632e168964ba20a863fd84d46b44bc82ffc5174ead595f35253bc972b8cd0ee31"
    "2e61cd35d9d990f9f871e90b768909d88311739321d846f7af89494f891ba4d32ded160893ae32d074fb0700ec1398918543bf95101c0144604cc4d4539f8b5c"
    "16577ae073be82232c35882854222749e9d8e0a8fbbf7081ee9c2b42a9f309e5187e88ba7cccdf4057e20ff2e0177574d8c34711913feebd5dab4f895af005d3"
    "0a60ab41c11f95fa605f57c10f8d34b800b7d8159e5f7b00a3b2cb5f2091a8462914e18873f7378eb210b493ce3991ac9808a9e9a4d41e104cfc2bacab72b617"
    "06c6f01aa8ca190a0e95409a41738505c13006cc008534ab8a68ebf9b71d74e128ef788c2018eae12c06b82f190cc97e580c3d3c563085068d0b62d67bc609af"
    "26d45b1aa0e972886118fa56b56e41df4d3acc761685f5b261ffd058201c6af639ec87e4a95dd94e6930d71722c6d1d7df329f2937cd1548345d26b767d678ba"
    "10bff0fcc663269e3376f4005d194dfd0febc1b302e807ae7947653a910fb6ed2c58d0a4646e33ac9f633d2c88a7acdb7a192c23aa13f1133b178fadeff93bd9"
    "255a12f7505a81b7387bbcaf2b69a02983fcb1f0760a5a354af777ac6f1b25b41ede0f41c98e5a789c12e1849ea83292fa0e2ec9e3c60904d40ea129aa9bfc8d"
    "37d6ddb158b07eee159e3f531df614299da753ea227e2ffbf270bc20b0513bab28f7cfe6a0b76b75b8dbeac43e039ba1ea126addb90ed9ca841c1167c2b8e6d4"
    "32e1ed2dbf09026b619f089e041d0628354276387e530b05aeeb8652f0cb20c53db54eb1d8c5286111eb66c02c2aee886c891f2d66e635b985ee915a0eff5dd9"
    "025c178b222bb3251458eacd3593f1871620ce561025d033c4c2a1354e92b2e22611a94466f9ef6e985fa72c1d2d2fbf053cbeb6be85d1c64ef357c2d459db54"
    "2454b42934012ff778e8e1e5c7c819fee2af51fadb592ea7d025c25ec92be9803f40092e86c6ff92369760f1ae2aecda1306844488f157271e7fb4674783d633"
    "1660a3b2599d67d031089bf39dfb32d5f7c1f39cc762c14624d4113cb6e6fe9f0530f1045ffb5c20a9f194c64d1bffba49dfb7544174935a437a32185ba5e9d2"
    "24be84fe06b6e3df8f63f25bf8132b99980122bbb57b427dcb9cce48e9c2732405172209042ea906e3ff5ea1e856c643cbf689e363bfcd74ec5a196360fa6d88"
    "3cd4ad01b5ceccb9cb65ac8ff460cc9a4a01c3dcdcdf95eb1366d31623d1c61114e9c2ef46ae06997baf594795cf642ee9755aab50c69b43a729f3519eaac4c7"
    "33ca75b3f0eee249ba79ab97f811adf195a71f59794633f5976ba10ebcceb3f910e52756ef1e9062ab5ab4a3e7abe29f01ca703e109dc57666f4bdf1c401977a"
    "152dc28205bb989f84fbe0a3e64b252ca66794ecac42c4680a2d65b275c522f828ee5dddc9ef49eca187049b82679c92a9be74e888b098c3f256cebf8eb6a467"
    "371a00f9d51e93a5a03d0b7f462b723cffd9bf007efd4b5726d13b8be1f482642eb7e75c62ba1d7f03cb784e41a6afedbcda222163972fc21085b1b564c36a89"
    "2a779ccb539ab7a8516cad9b7b6bef5d835d73a49f9256f6bdd23430aa4b6176351ca417a677264f4df829ffa55bff4e3490dea36dc225b90f62a7fa9781637c"
    "109ad285b5b20bdeb94efe97b1c8afc0b84f7b41d9242e9e58ddc3c5093c81ae082af6fd0d473630b2b8a2bc9c3c6c495b69affe456cf7cee11714c3c3c31d16"
    "1461c7f090cbda8b253994a27c72a0b29928db3aefa4e4a48cb2025d611f8af80b2ee969275d2a3afb5c3ac05146da01ee3589add766f22be6331bbed92cd0f1"
    "1d11a5a41cfdc731ecd7e52e3fc0ea81b2fe0bbb2801d148f75a05502903007a21936b3709c9ddd228f6e0aaa224955afd9b411fd260f42ad988d2920d39261e"
    "062320c5546cfe6217f6db99664de360cf6f96e8ecc28b4dba45254f1508ed920de133d07af9bdfdbb3ddfaab9107d2c9e03c630bf11a159216b2fa0fe0e667d"
    "35617094e3c1ecdb07317eadd26c63985d01bc36025637191c79dc65359ccbe139042151c20fa2181845f35474d65b806d93f63448d5a5567478d0610442a97e"
    "2f88df0574fd97b6d0bcebb78ecf6769bd59aeed451f7d730a8d5481db79d68025fe91a88205b5698bd33087cd536326fc4ac8ec977ec807edc91cb72fe48a9f"
    "1b1775ad9c2ba1f118ce3b216324aff9a8d6a16e75745787031a71e5e49ee8811ca5356d21e15245f06da068e58121e48e7a9ab2b6b562fec7b9569d870d1306"
    "06af4c91a11c52a5f02f13d8fe5a54b47c1c2c18212b5dafbaae1c2bbdee12490941789280992dab6bc83d32da898d379f261fc54806d67718c33ec0db836a4a"
    "096d4deca9fd80930e56d62adf81e3fb15e9807041cbdbaba5033c878141211b35367b942f71e94c6699742642a6c6a2c14ad81e10a8c8bda2e8f6f45f3a1630"
    "20337671bc9d81451d638bc5f2d10caed48756373e93c5bc5d74aee8a21921823eb77d9c0afbd28c29159cbdaacb193c1b54282c4c6ab45ff23cfa21a60a6b33"
    "3f7a9145cafc9f7e623f0e8ffad7eba26cede885c92b0f045c8f8d23504416520a0b04b04775f033845870cf4d779d60dc8737800c3f9ff01bba6187ff9b6cb7"
    "059830cd83d371e5b9e629fa432d3f2456002bbe460926dbec347a8cbfa3f6231c7d70a41850b060aa600fb388961d6ec2914a44af5b27dcf0974e6620674486"
    "2fbdb6819b90002cfff42f87a37e1f7e804974280f792a3b09c3e6844ec64c401d419da8b49bd73f5f43a8edc44b16114ae57aa251bf34faf86b58c36df28ec8"
    "2fcd8a73ef6217c754f8b6ec6cac929d22b6ce02ff0f4a7897a92612ab01510539a250eb25a92ea23bf75c9a37f2674ac0a410ca09810533ac44ca6c34b07ca1"
    "285855ef5de9622818dbc87cccd092a98b4c7dab24a2c546b43ef85ee9c1d9252ef973b323eb9f2dacd5a60002149109669b88ff52e8714b69be770a8ddbaf90"
    "11920f37c58326cfabcced87523d3cd90139c1a1195d0dad4d51bbdcc1cbb88c31057f191bda3f1eb5b6046f0bb930dfc97b8ca505eaa4daa1f747d6f21e1752"
    "25154f7ac76edfc82196797946e293e8c8a7fb88fa583f929aad0fe50ea897f317ace9f6367ac29273dbce8eccd375584c343adf14173d9b5a2573b5ff110577"
    "2efb03fdba217d2601c209f6d3aa19c25822c2c4668b27748a6a584b25e488b81bd0b43cf6ac7b6cd535a6c94e329ce6bc1d58d6ec3fc980d4df42944c639d09"
    "2bbadb54fd142142e5d9da726c6effc16e6add297776036a245dd4998df2a72a30159ecc49fe867eb8adc027605f0480c079aa5a6183056d6cdbe5db827c86b9"
    "26e945e1ec402504a6ed02d41a30a4562c0c559743e089bbc72e8a29d2f9cfc8060ac054a5db07d9c3b43e3baa677f8be1c659644c5bd9cea2202e4d5b258f4c"
    "1e4ba404df70c4b25e94dc2f4506d1ce9aad21bfafd908b25dac884b545bd96d3ee4d554f56f3712029c9936bf7adbe897334592046b6442eb236159efedf7c1"
    "3f190b8ce44186a9a0be8c63cbd7f5a367cf64464b316b2a2770d117d11afea42f27f767edf5209aaebd36d25477daca86e032bdd7e4c7bd2d054a00fb999fc7"
    "3e340445d8f274a2417ac07b2c83d6a4264e60af0e67193d47e043b0a82649c1373a9dfa29c8a12b7aea71ef6ccfbf371e93df71aefbcfeb37513542d19dfd9b"
    "2cf7fb4f8e34330256543c7be2b082e49c18591f6e1c3a5a6c523f2185d060a31187d223845b0f888a340dff2cc6f50bac15f7520f8b42b9aeddd3f9e45b697e"
    "13b37fdc3daa817b242c6975ee13c2a9b79595ddbc15bb52dad35f16aaed68fb2b70dc6b83faaf01e662fe5f488e695fa9123bfbb82c00329b1e76c6b262a284"
    "205b55ea84e99f479a3a65ed581eeae8da778031843cc16070ffaf1638ddb55f198c04b22df46de4f139c4a6c4aa889fe140e9deb97ec1e5d83e36ac7429d5d4"
    "2e333c8d9b7786b891fcfe79ae56b4ea8bdab8e64f9bc5ce5bf32b48b20de75d0a47e570b4ea649089bba90bf61540edae5a8b037bf59110fbb5cb320d71595e"
    "1eb02ce09ed3c42604fa93fb09fac1e5de0b66a5678722308044dec1ac6c90d211c879e6cc2001607e1729b822dcfaa9a4c10a25d354fb0220f4ab5e9e3dec64"
    "04b806f5fc40f15e663eac16ba02923d97a2aca5f0efea8e8955a3ebc328cfa13c671c8185114e52c21f7b779d05b6e76033737fd91cca5366554eb1c4910d0a"
    "33c5d496652b2dbdfd3281239d59ff1c1563814791b2afc1805ef9dcf20b49db26f047d6b5d2b3e74ad01e1635877fec3d2415c273cf9e078f3a035260a761ef"
    "17ae35d76c90b9906e2a8364786001e19ef5942f85db2eea7726c832574811542111fb41b79e1ed7b52ab074344555c1339f6dead74c81d02f2fe37dad97bccb"
    "354608988a63494d3d2e11d12f40981cee7e2e5e438e80bb2e976628f98a53b327c26d5998de1ed7dcad2c1d9406af2d0afc389443f7706e67ad5dab07b98a25"
    "26e82b78ed77fa2c7ab0d9d86fe9b2b313c29ec0a20d31d99e7ceb88b4a61a893c9f896389f9168cd521e81f4c4c6e24dbfb316a685ef8a4a59e7810bc1af909"
    "00fddd234b11d1b77ff3595b74c94a57a9b7ca4605c626a4e70aa1de721edbc233f13cbaa0e9196a78dbd6c9d34827b74c749a37b337f5ffa2df7b8f0e3b6c21"
    "32060e681369e9d8ab9f49dc6978cd85292cf1c908b1bacdcd7585fa7f8363d139c41360d52142a4e304dcda3b1ab0d7eedce909e07462196c4f459c5edc9748"
    "2cb7647a82d0e70c9f9ef883157141fb657315bff86c274287181b816cbff53510aad98fc92ae62c7211437240dad844416d858f2b6ff9f85b8d2a8372d1c9c4"
    "39e3eecf71a7ae2934f557cf2af1ee809754caf22858816b84eac74a646e82463f92e6654a83ebe985ddbab5e9af40c00283536cd0ac92c96e0fec7c22a2d24f"
    "1a4cef4f366fa80772b85b9484942bc3b579cd3a36a9ef25e7999b9a9d1f23c92fe1d605af674260ae9e13cf71ee8f6a3bebf4e3ca4ed0ba394c695e9d252cab"
    "145f74e0790888452e102444c8d28be2192d392c23c81a6935a6697b803d5f2d295d8c45443dbc0a49882de53c92a295b4f67cba2c49a945def3a9f71d53415d"
    "0f10617eb0f69195822e0518ad06efc45d33b14a68f93a9149abb0f89eb19e432d6cf48b81919824fb6cbbd325b14db6f4d29eed69b3b49cdd45b753aa32cb3e"
    "2c691a5519e9c0c89d496d6b60229bc852644573b45f0fb08b9a3bb8dd01cc6f3e50344adf9e70181e4f1df0b87dc829399c9ee2badb2e13c61728f79da7e697"
    "16591f51a54464eeffe9c42af21e6c8cc2a42392121a1e6afdd438569e98d90f1947350278ed8b4ac29c88486db3259d8c0a1e5e4b81ef93ca6c9cea8c8f107a"
    "3d9e5c3252cc09dc78ef80a16f38150c7944e8fb27f2f29cd5cd3ae48b2b19b90039e7c187e0b64f15757e5ac90bf4729d6ad6628ea7b4a8644992e8640af67d"
    "328144c12fffacabff017f0726c86f42ecaad7435eff270f462743f0126efabe289a1a58eb1dc10717fac769b508156d581d8b63aed8fe6902e08bcddf9e3395"
    "057bfbceaa7f9d5110feb295922ea73006a70b2553057ed6343724cac8bf4ea925188b12757e81d8e10352d5a6b540a61737b057aa34afb88c56e6a17f1021e4"
    "1a6a14f5b7a8fa4ed50a60244fbba4bc5470e4cd4ca7a326d8ae8664bc19517e06ed5244e5e6e55c987fe995cf281e6d873e8750d50f2813f13d6609528f0889"
    "3d405c061d987d6d24e705f8736185498f9454ee641ca25331735e3183b892b51cbe945e02625d9af40f5a2945a311fc95246ae07cce8c0777265fbc01facade"
    "010e279901e0b4a08f590e5a44b6667b3e608bc7d2411e9190c6538a916ea2981ec2e81eba84f4527aaef43f2ea98d3edcf8f753c705a54b53841c264b1d8d5e"
)
_MDS = (
    "0bc7bd43470f271edd561175959cad06bb21d64fa314a778873762e6ffb4a5ca21a33ba4ebd3dff40b654a6b390cb28f9eca5e028831b94079ea43b97f1bfffc"
    "3185adbdc93210522ae0cc0eab26cc7077a14f1263f1714cdce8e4cd293208b1164cd45138652570ac0442e35cde96aa4fb24c86983bb1b2b1620758f5caf318"
    "25de1627ec1a5754e9c0db6969b0cc16a08f57225c1ffd9db833abc204f5612b1f690f9372cca3a645304689367c2e0c823241c68dd5eaeb67be04f351680a4f"
    "06c364440aa3b6cf17615d7114a87bdd15917ee6c2d6ec8451336adead4ab5a7250b797d72cab6bdcf47520851e6d9e069927ff59ca0038c81fab3c8f2ec2261"
    "2557460f3563ba3aa6c4a826ba8639377129acef2f2589b1302dcc8b61eea7bf"
)
_PREFIX = (  # состояние Poseidon после «MinaSignatureMainnet»
    "37c222ad32094770dbd13764c7b0a052fd6c78044738884b33d61dd9a9a4969410b8df535d1ade92db6728cff856f1f788a029e44316ad76d9711055c69cd333"
    "00613894aac2c350c01e378e013ad559b81e87dced63d7f1f56da9908a21e6e4"
)


def _nums(s):
    return [int(s[i:i + 64], 16) for i in range(0, len(s), 64)]


_RC, _MDS, _PREFIX = _nums(_RC), _nums(_MDS), _nums(_PREFIX)


class MinaError(Exception):
    pass


# ---------- кривая Pallas: y² = x³ + 5 ----------

def _dbl(p):
    x, y, z = p
    if not z:
        return p
    a, b = x * x % P, y * y % P
    c = b * b % P
    d = 2 * ((x + b) ** 2 - a - c) % P
    e = 3 * a % P
    x3 = (e * e - 2 * d) % P
    return x3, (e * (d - x3) - 8 * c) % P, 2 * y * z % P


def _add(p, q):
    if not p[2]:
        return q
    if not q[2]:
        return p
    x1, y1, z1 = p
    x2, y2, z2 = q
    a, b = z1 * z1 % P, z2 * z2 % P
    u1, u2 = x1 * b % P, x2 * a % P
    s1, s2 = y1 * z2 * b % P, y2 * z1 * a % P
    if u1 == u2:
        return _dbl(p) if s1 == s2 else (1, 1, 0)
    h, r = u2 - u1, s2 - s1
    h2 = h * h % P
    h3, v = h * h2 % P, u1 * h2 % P
    x3 = (r * r - h3 - 2 * v) % P
    return x3, (r * (v - x3) - s1 * h3) % P, h * z1 * z2 % P


def _mul(point, k):
    out, q = (1, 1, 0), (point[0], point[1], 1)
    while k:
        if k & 1:
            out = _add(out, q)
        q = _dbl(q)
        k >>= 1
    if not out[2]:
        raise MinaError("Mina: точка на бесконечности")
    z = pow(out[2], -1, P)
    return out[0] * z * z % P, out[1] * z * z * z % P


# ---------- адреса ----------

def _b58enc(raw):
    raw += hashlib.sha256(hashlib.sha256(raw).digest()).digest()[:4]
    n, s = int.from_bytes(raw, "big"), ""
    while n:
        n, r = divmod(n, 58)
        s = B58[r] + s
    return s


def _b58dec(s):
    n = 0
    for c in s:
        n = n * 58 + B58.index(c)
    raw = n.to_bytes((n.bit_length() + 7) // 8, "big")
    if hashlib.sha256(hashlib.sha256(raw[:-4]).digest()).digest()[:4] != raw[-4:]:
        raise ValueError("контрольная сумма")
    return raw[:-4]


def address(pub):
    return _b58enc(b"\xcb\x01\x01" + pub[0].to_bytes(32, "little") + bytes([pub[1] & 1]))


def parse_address(addr):
    """Адрес B62… → (x, нечётный ли y)."""
    try:
        raw = _b58dec(str(addr).strip())
        x = int.from_bytes(raw[3:35], "little")
        if len(raw) != 36 or raw[:3] != b"\xcb\x01\x01" or raw[35] > 1 or x >= P or pow(x ** 3 + 5, (P - 1) // 2, P) != 1:
            raise ValueError("формат")
    except (ValueError, IndexError):
        raise MinaError(f"Mina: неверный адрес {addr}") from None
    return x, raw[35]


def keys(secret):
    """Ключ сети Mina из секрета бота: (число, точка, адрес)."""
    k = int.from_bytes(hashlib.sha256(b"htx-mexc mina v1:" + secret).digest(), "big") >> 2
    pub = _mul(G, k)
    return k, pub, address(pub)


# ---------- подпись ----------

def _bits(n, count):
    return [(n >> i) & 1 for i in range(count)]


def _num(bits):
    return sum(b << i for i, b in enumerate(bits))


def _poseidon(state, fields):
    state = list(state)
    fields = fields + [0] * (len(fields) % 2)
    for i in range(0, len(fields), 2):
        state[0] += fields[i]
        state[1] += fields[i + 1]
        state = [(s + _RC[j]) % P for j, s in enumerate(state)]
        for r in range(1, len(_RC) // 3):
            a, b, c = (pow(s, 5, P) for s in state)
            state = [(_MDS[3 * j] * a + _MDS[3 * j + 1] * b + _MDS[3 * j + 2] * c + _RC[3 * r + j]) % P for j in range(3)]
    return state[0]


def _memo_bytes(memo):
    raw = str(memo or "").encode()
    if len(raw) > 32:
        raise MinaError("Mina: memo длиннее 32 байт — не отправляю")
    return b"\x01" + bytes([len(raw)]) + raw + bytes(32 - len(raw))


def sign_payment(k, pub, to, amount, fee, nonce, memo="", valid_until=NO_EXPIRY):
    """Подпись обычного перевода: (field, scalar)."""
    tx, todd = parse_address(to)
    odd = pub[1] & 1
    token = _bits(1, 64)
    bits = (_bits(fee, 64) + token + [odd] + _bits(nonce, 32) + _bits(valid_until, 32) + _bits(int.from_bytes(_memo_bytes(memo), "little"), 272)
            + [0, 0, 0] + [odd] + [todd] + token + _bits(amount, 64) + [0])
    fields = [pub[0], pub[0], tx]
    seed = [b for f in fields + list(pub) for b in _bits(f, 255)] + bits + _bits(k, 255) + _bits(1, 8)
    n = _num(seed).to_bytes((len(seed) + 7) // 8, "little")
    rk = int.from_bytes(hashlib.blake2b(n, digest_size=32).digest(), "little") & ((1 << 254) - 1)
    r = _mul(G, rk)
    if r[1] & 1:
        rk = Q - rk
    packed = [_num(bits[i:i + 254]) for i in range(0, len(bits), 254)]
    e = _poseidon(_PREFIX, fields + [pub[0], pub[1], r[0]] + packed)
    return r[0], (rk + e * k) % Q


# ---------- нода ----------

async def ask(session, url, query, variables=None):
    async with session.post(url, json={"query": query, "variables": variables or {}}, timeout=aiohttp.ClientTimeout(total=20)) as r:
        if r.status >= 500 or r.status in (403, 429):
            raise MinaError(f"Mina: нода ответила HTTP {r.status}")
        data = await r.json(content_type=None)
    if not isinstance(data, dict) or data.get("errors") or not data.get("data"):
        err = (data.get("errors") or [{}])[0] if isinstance(data, dict) else {}
        text = str(err.get("message") or data)
        raise MinaError(f"Mina: {text if len(text) < 260 else text[:60] + ' … ' + text[-190:]}")  # причина — в конце
    return data["data"]


async def ask_any(session, nodes, query, variables=None):
    last = None
    for url in nodes:
        try:
            return await ask(session, url, query, variables)
        except (MinaError, aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
            last = e
    raise last if isinstance(last, MinaError) else MinaError(f"Mina: ноды не ответили ({type(last).__name__})")


async def account(session, nodes, addr):
    """(баланс в нано, nonce) или None — такого кошелька в сети ещё нет."""
    d = await ask_any(session, nodes, "query($a: PublicKey!){syncStatus account(publicKey:$a){balance{total} nonce}}", {"a": addr})
    if d.get("syncStatus") != "SYNCED":
        raise MinaError("Mina: нода догоняет сеть, подожду")
    a = d.get("account")
    return (int(a["balance"]["total"]), int(a["nonce"] or 0)) if a else None


async def pending(session, nodes, addr):
    """Свои переводы, которые отправлены, но ещё не в блоке, — со всех нод."""
    seen, ok, last = {}, False, None
    for url in nodes:
        try:
            d = await ask(session, url, "query($a: PublicKey!){pooledUserCommands(publicKey:$a){hash nonce amount source{publicKey} receiver{publicKey}}}", {"a": addr})
        except (MinaError, aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
            last = e
            continue
        ok = True
        for c in d.get("pooledUserCommands") or []:
            if c["source"]["publicKey"] == addr:
                seen[c["hash"]] = c
    if not ok:
        raise MinaError(f"Mina: ноды не ответили ({type(last).__name__})")
    return sorted(seen.values(), key=lambda c: int(c["nonce"]))


async def _wait(session, nodes, me, tx_hash, nonce):
    """Ждёт перевод в блоке. Пока не в блоке — nonce кошелька не меняется."""
    deadline = time.time() + WAIT_SEC
    missed = 0
    while time.time() < deadline:
        await asyncio.sleep(15)
        try:
            acc = await account(session, nodes, me)
            if not acc or acc[1] <= nonce:
                continue
            d = await ask_any(session, nodes, "{bestChain(maxLength:30){transactions{userCommands{hash failureReason}}}}")
        except MinaError:
            continue  # нода моргнула: перевод уже отправлен, ждём дальше
        for b in d.get("bestChain") or []:
            for c in b["transactions"]["userCommands"]:
                if c["hash"] == tx_hash:
                    if c.get("failureReason"):
                        raise MinaError(f"Mina: перевод {tx_hash} не прошёл: {c['failureReason']}")
                    return
        missed += 1
        if missed >= 4:
            raise MinaError(f"Mina: перевода {tx_hash} нет в последних блоках — проверь в minascan.io")
    raise MinaError(f"Mina: перевод {tx_hash} не попал в блок за {WAIT_SEC // 60} минут — проверю снова")


async def send_all(session, nodes, key, to, memo=None, only=None):
    """Пересылает все MINA (или пробную сумму only, в нано) на to с memo. На адрес, которого ещё нет в сети, уходит только проба. (хэш, отправлено в нано). Повтор не удваивает: сначала смотрит, не летит ли уже перевод."""
    k, pub, me = key
    to = str(to).strip()
    parse_address(to)
    _memo_bytes(memo)
    if to == me:
        raise MinaError("Mina: адрес биржи совпал с кошельком бота — не отправляю")
    fly = await pending(session, nodes, me)
    if fly:
        c = fly[0]
        await _wait(session, nodes, me, c["hash"], int(c["nonce"]))
        if c["receiver"]["publicKey"] != to:
            raise MinaError("Mina: дождался прошлого перевода, теперь отправлю этот")
        return c["hash"], int(c["amount"])
    if only is None and not await account(session, nodes, to):
        raise MinaError(f"Mina: адреса биржи {to} нет в сети — не отправляю")
    acc = await account(session, nodes, me)
    amount = acc[0] - FEE if acc else 0
    if only is not None:
        amount = min(amount, int(only))
    if amount <= 0:
        raise MinaError(f"Mina: на кошельке {me} нет MINA для пересылки")
    nonce = acc[1]
    field, scalar = sign_payment(k, pub, to, amount, FEE, nonce, memo)
    query = ("mutation($i: SendPaymentInput!, $s: SignatureInput){sendPayment(input:$i, signature:$s){payment{hash}}}")
    var = {"i": {"from": me, "to": to, "amount": str(amount), "fee": str(FEE), "nonce": str(nonce), "memo": str(memo or ""),
                 "validUntil": str(NO_EXPIRY)}, "s": {"field": str(field), "scalar": str(scalar)}}
    try:
        tx_hash = (await ask_any(session, nodes, query, var))["sendPayment"]["payment"]["hash"]
    except MinaError:
        # Ответ мог потеряться уже после приёма перевода: смотрим, не летит ли он.
        await asyncio.sleep(8)
        fly = [c for c in await pending(session, nodes, me) if int(c["nonce"]) == nonce]
        if not fly:
            raise
        tx_hash = fly[0]["hash"]
    await _wait(session, nodes, me, tx_hash, nonce)
    return tx_hash, amount
