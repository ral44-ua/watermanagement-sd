# Prompts de IA usados por David

## · (CENTRAL): plan de trabajo

Contexto que se le dio a la IA: `CONTEXTO.md`, el documento de contratos entre módulos, el
enunciado de la práctica, el tutorial de Kafka con Docker y la presentación de Kafka.

1. «soy david, dime cómo tengo que empezar con el proyecto»
2. «Propón un orden de implementación para las funcionalidades principales de CENTRAL».
3. «sigue lo que tienes en tu contexto unicamente»
4. «¿Cómo puedo planificar las pruebas de integración de CENTRAL con Kafka y el resto de componentes?».
5. «Revisa el plan de trabajo de CENTRAL y propón mejoras para cumplir los requisitos del proyecto dentro del plazo establecido».
6. «ayer hice hasta d1 y mi compañero hizo hasta su r4, dime un breve resumen de lo que llevamos en conjunto»
   
## · D2–D5 (subir y probar)

7. «hola, el otro dia hice hasta d1, dime como seguir»
8. «Revisa los posibles errores que pueden aparecer al subir los archivos al repositorio».
9. «¿Cómo puedo comprobar que los diferentes módulos funcionan correctamente».
10. «¿Cómo puedo verificar que D2–D5 están correctamente subidos, probados y preparados para su entrega?»
11. «cuanto me faltaria para terminar?»

## · E1–E3 (Python 3.9, panel, Docker y Railway)

12. «Ayúdame a configurar las dependencias necesarias para ejecutar el proyecto en Python 3.9»
13. «Revisa el funcionamiento del panel y ayúdame a detectar posibles errores».
14. «¿Cómo puedo configurar Docker para que todos los componentes tengan las dependencias necesarias?»
15. «Explícame cómo desplegar el proyecto en Railway utilizando Docker»
16. «Ayúdame a probar el despliegue en Railway y comprobar que el panel y los servicios funcionan correctamente»
17. «Comprueba si la practica cumple todos estos requisitos»

## · Despliegue
18. «Ayúdame a configurar los servicios necesarios para desplegar el proyecto»
19. «Ayúdame a configurar la conexión entre Railway y Kafka»
20. «¿Cómo puedo comprobar que todos los servicios se inician correctamente en Railway?»
21. «¿Cómo puedo comprobar que CENTRAL, Engine y se comunican correctamente?»
22. «Revisa la configuración del despliegue»
    



## · Release 2
1. «Ayúdame a adaptar CENTRAL para autenticar estaciones mediante tokens firmados y comprobar su caducidad».
2. «¿Cómo puedo almacenar de forma segura las claves AES de las estaciones para recuperarlas después de reiniciar CENTRAL?».
3. «Explícame cómo integrar el cifrado AES-256-GCM en los mensajes Kafka que recibe y envía CENTRAL».
4. «¿Cómo puedo implementar en CENTRAL la restauración y revocación de las claves de una estación?».
5. «Ayúdame a registrar en la base de datos los eventos de auditoría, incluyendo fecha, acción, parámetros e IP».
6. «¿Cómo puedo crear una API REST para consultar estaciones, operarios, riegos y eventos de auditoría?».
7. «Explícame cómo proteger la API interna de CENTRAL para que solo puedan utilizarla API_Central y WM_Registry con una clave compartida».
8. «¿Cómo puedo integrar los avisos de alta y baja que envía WM_Registry con el estado de las estaciones almacenado en CENTRAL?».
9. «Ayúdame a gestionar la recuperación de CENTRAL cuando se reinicia, conservando las estaciones, las claves y la información de los riegos».
10. «¿Cómo puedo probar la resiliencia de CENTRAL cuando se desconectan Registry, Kafka o una estación y comprobar que los servicios se recuperan correctamente?».
11. «Explícame cómo organizar las rutas y la lógica de API_Central para consultar los datos de CENTRAL sin acceder directamente a la base de datos desde el exterior».
12. «¿Cómo puedo implementar la autenticación de las peticiones de escritura de WM_W mediante WM_API_KEY?».
13. «Ayúdame a implementar los endpoints de API_Central para consultar estaciones, operarios y riegos, siguiendo los contratos del proyecto».
14. «¿Cómo debe responder API_Central cuando CENTRAL no está disponible y cómo puedo comprobar que devuelve un error 503?».
15. «Explícame cómo debe funcionar WM_Registry para registrar una estación, renovar su token y tramitar su baja mediante la API REST HTTPS».
16. «¿Cómo puedo hacer que WM_Registry avise a CENTRAL de las altas y bajas y reintente el envío si CENTRAL no responde?».
17. «Ayúdame a comprobar que los tokens firmados por WM_Registry se validan correctamente en CENTRAL y que se rechazan cuando han caducado o no son válidos».
18. «¿Cómo puedo conservar la base de datos SQLite de CENTRAL entre despliegues utilizando un volumen persistente?».
19. «Revisa la configuración de los servicios wm-central, wm-registry y wm-api para comprobar que las variables de entorno y las claves compartidas coinciden».
20. «Ayúdame a preparar pruebas de integración para verificar la API REST, la auditoría, la persistencia de datos y la recuperación de CENTRAL».
