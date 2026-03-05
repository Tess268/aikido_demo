# Systeemontwerp assignment repository

This repository contains the assignment submission of


* Estée Kerschaever

* Myrthe Van Lembergen

* Rama Azizi

* Robbe Breens

* Tess D'Haese

## Demo

To run it without the script:
1. Navigate to the directory containing the `docker-compose.yml` file, the /src-folder in a terminal.
2. Run the following command to build and start the microservices:

   ```bash
   docker-compose up --build
   ```

To run it with the script:
1. Navigate to the folder 'sysdesign-2025-2026-project-group-6' in a terminal.
2. Run the following command to build and start the demo:

   ```bash
   bash demo.sh
   ```
3. When asked "Select the microservice you want to test:", answer with the according number of the microservice. Press 0 to exit the demo and to stop the containers.
4. In Docker Desktop, the logs of each service can be found.
5. The saga is started with the POST checkin command, when looking in the logs of the inspection service, "Workflow started for wagon 1: assigned track 1, repair scheduled with repair 3" means it succeeded. Otherwise the compensation path will start and result in checkin that will be cancelled.


## Tutorials

This repository contains two optional tutorials.

* [Building Microservices in Python with Docker Compose](./tutorial-microservices.md)
* [Generate code from OpenAPI specification](./tutorial-openapi.md)

## Copyright

You can use and modify this lab as part of your education, but you are not allowed to share this lab, your modifications, and your solutions. Please contact the teaching staff if you want to use (part of) this lab for teaching other courses.

Copyright © teaching staff of the course "Systeemontwerp" at the Faculty of Engineering and Architecture - Ghent University.