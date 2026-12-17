# Prompts de IA usados por Rubén


## · R1–R3 (protocolo, Monitor y Engine por sockets)
1. «Explícame cómo funciona la comunicación mediante sockets TCP entre el Monitor y CENTRAL y qué información deben intercambiar».
2. «Soy ruben y voy a empezar con mi parte del proyecto, guiame.»
3. «entonces tengo que subir ese archivo ?»
4. «¿Cómo puedo comprobar que el Monitor detecta correctamente cuando el Engine se desconecta o deja de enviar información?».
5. «puedo hacer la R2 si la D1?»
6. «donde van los dos archivos?»
7. «¿Cómo puedo evitar que el Engine vuelva a ejecutar órdenes antiguas cuando se reinicia?».
8. «como llamo a este commit?»
9. «el R3 depende de alguna parte de david?»
10. «donde va el archivo» / «puedo probar que funcionan estos archivos?»
11. «R4 depende de alguno ?» / «con el gitpush ya se deberia mostrar en el repositorio de github?»
12. «Revisa los posibles errores de mi implementación y propón pruebas para comprobar que el sistema sigue funcionando cuando se desconecta o reinicia alguno de sus componentes».

## · (Engine con Kafka) y estructura de carpetas

13. «vale , d1 ya esta hecho , como junto lo mio con lo que ha hecho mi compañero y seguimos con lo siguiente?»
14. «Ayúdame a implementar un consumidor Kafka en el Engine que reciba las órdenes de riego enviadas por CENTRAL y procese cada mensaje correctamente».
15. «¿Cómo puedo configurar los topics de Kafka que necesita el Engine para recibir órdenes y enviar información de telemetría?».
16. «Ayúdame a implementar el procesamiento de mensajes JSON recibidos desde Kafka, comprobando que contienen los campos necesarios antes de ejecutar una orden»
17. «Ayúdame a crear un fichero de configuración para el Engine donde pueda definir la dirección del broker Kafka, los nombres de los topics y otros parámetros necesarios sin tener que modificar el código».

## · Fusión de R4, R5 (FO) y reestructuración

18. «Metete al repositorio de github y dime como va el proyecto y que me falta a mi como ruben»
19. «ayudame a fusionar R4 y hacemos R5»
20. «¿Cómo puedo fusionar correctamente las funcionalidades de R4 y R5 del Front Office?»
21. «Revisa la estructura del proyecto y propón mejoras para facilitar su mantenimiento»

Pruebas de R5: tests de la lectura del fichero con pytest, y prueba completa con Kafka y un
CENTRAL falso que contesta a las peticiones (modo fichero con una petición aceptada, una
denegada y una línea errónea; modo manual).

## · Release 2
1. «Explícame cómo adaptar el Monitor para dar de alta una estación mediante WM_Registry y guardar el token recibido».
2. «¿Cómo debe autenticarse el Monitor en CENTRAL mediante TLS usando el token de la estación?».
3. «Ayúdame a implementar el intercambio de la clave AES-256-GCM entre el Monitor y el Engine».
4. «¿Cómo puedo cifrar y descifrar los mensajes Kafka que intercambian CENTRAL y el Engine?».
5. «Explícame cómo debe procesar el Engine los mensajes de wm.ws.commands, incluyendo LATIDO, PARADA_CLIMA y FIN_CLIMA».
6. «¿Cómo puedo adaptar el Engine para enviar telemetría cifrada a CENTRAL mediante wm.ws.telemetry?».
7. «Ayúdame a gestionar la revocación de la clave de una estación y evitar que el Engine continúe un riego con una clave inválida».
8. «¿Cómo puedo hacer que el Front Office reciba avisos pendientes de Kafka al reiniciarse, usando el último offset de su grupo?».
9. «Revisa la integración de WM_Registry con el Monitor para comprobar las operaciones de alta, renovación de token y baja».
10. «¿Cómo puedo probar la recuperación del Monitor y del Engine cuando se reinicia CENTRAL o se pierde la conexión entre los componentes?».
11. «¿Cómo puedo organizar las carpetas de WM_WS para separar el Monitor, el Engine, la comunicación y la configuración sin duplicar código?».
12. «Ayúdame a configurar los productores y consumidores Kafka del Engine con los topics definidos en los contratos del proyecto».
13. «¿Cómo puedo validar los mensajes JSON recibidos por Kafka antes de ejecutar una orden de riego?».
14. «¿Qué debo hacer para que el Engine gestione correctamente los errores de conexión y vuelva a conectarse a Kafka?».
15. «Explícame cómo debe actuar el Monitor cuando CENTRAL rechaza el token o indica que la clave de la estación ha sido restaurada».
16. «¿Cómo puedo integrar en el Front Office las peticiones de riego y la consulta de estaciones usando Kafka?».
17. «Ayúdame a comprobar que las peticiones del Front Office se procesan en orden y que se informa correctamente de las aceptadas y rechazadas».
18. «¿Cómo puedo probar el alta, la autenticación, el envío de telemetría y la baja de una estación con los procesos reales?».
19. «Revisa los contratos y la implementación de WM_WS para detectar incompatibilidades entre el Monitor, el Engine y CENTRAL».
20. «¿Qué cambios debo revisar en WM_WS y WM_FO para que funcionen correctamente con los servicios de la Release 2 desplegados?».


