FROM eng-docker-dev.artifactory.uscc.com/uscc-ubi8-py311-ora19c:Dec24
MAINTAINER Andrew Spear andrew.spear@uscellular.com
WORKDIR /app
ADD . /app
#RUN yum install gcc glibc-devel gcc-c++ openssl cyrus-sasl-devel krb5-libs krb5-workstation krb5-devel -y && yum clean all
RUN yum install krb5-workstation -y && yum clean all
RUN pip install --upgrade pip
RUN pip install --no-cache-dir -r requirements.txt
RUN chmod +x /app/start_api.sh
EXPOSE 8080
USER 1001
CMD /app/start_api.sh
