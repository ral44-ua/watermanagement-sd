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

## · Release 2: reparto, forma de trabajar y decisiones

Contexto que se le dio a la IA: el enunciado de la Release 2, su guía de corrección, el
tutorial de servicios web (API REST) y el ejemplo de sockets seguros en Python.

22. «Esta es la parte dos de la práctica, divide el trabajo entre mi compañero y yo equitativamente».
23. «Sí, pero quiero que cada vez que haya que tomar alguna decisión de diseño me digas qué opciones hay y cuáles son los pros y contras, y te diga cuál es la decisión final».
24. (Sobre las partes opcionales) «De momento esa parte no la quiero hacer».
25. «Haz la opción más sencilla de explicar a la hora de la defensa; me refiero a que no escojas lo más técnico».
26. «Aun así, sigue preguntándome».
27. «Quiero que vayas creando un archivo según vayas haciendo el proyecto en el que vayas indicando qué decisiones has tomado, por qué, cómo defenderlas, qué me pueden preguntar sobre esos temas y cómo defenderme de ello».

En cada decisión la IA proponía opciones con pros y contras y yo elegía. Las elegidas:
cifrado AES-256-GCM, token firmado con HMAC, socket Monitor–CENTRAL con TLS comprobando el
certificado de CENTRAL, Registry por HTTPS con el dominio de Railway, token guardado en el
volumen del Monitor, clave al Engine por su socket, IP del PC pasada por el script,
riego pendiente si se revoca la clave, tecla 'c' para alterar la clave, LATIDO cifrado, IP
del operario en cada petición, Front con Express que reenvía a API_Central (HTML sin
librerías, refresco cada segundo), Registry avisa a CENTRAL de altas y bajas y reintenta, y
en Railway todo desde main con secretos generados por Railway.

## · Release 2: R3–R7 (Monitor, Engine, FO, Front, Registry y despliegue)

28. «Comprueba cómo va el proyecto y sigue con la siguiente fase».
29. «Sí, sigue con R3».
30. «La próxima vez, añade a los comandos hacer una rama ruben, y sigue con la R4».
31. «Sigue» (R5).
32. «Sí, sigue con R6».
33. «Luego comprueba en el repositorio si mi compañero ha hecho algo».
34. «Sí, sigue con R7».
35. «¿Ya funcionan los tests?» / «Arréglalo tú» (fallo de los tests de WM_W en Windows).
36. «Mira el repositorio, mira lo que le queda y haz lo de Railway».
37. «Dime exactamente qué tiene que hacer David».
38. «¿Pero lo de David por qué es? Tenemos que desplegar en otros ordenadores que no son los nuestros, ¿no cambia la clave ahí?»
39. «Sí, redáctalos» (estos prompts).

Pruebas de la Release 2: tests con pytest y node:test (336 + 5), una prueba con todos los
procesos reales y Kafka en Docker (alta, baja, CENTRAL caída y vuelta, sin claves en los
logs), construcción de las 8 imágenes Docker y comprobación del despliegue en Railway.


