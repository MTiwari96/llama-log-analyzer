
package com.example.loganalyzer.service.email;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Service;

@Service
public class EmailService {

    @Autowired
    private JavaMailSender mailSender;


    public void send(String traceId, String analysis) {
        SimpleMailMessage message = new SimpleMailMessage();
        message.setTo("manish.tiwari@telekom-digital.com");
        message.setSubject("LLM Fix Suggestion [Trace ID: " + traceId + "]");
        message.setText(analysis);
        mailSender.send(message);
       System.out.println("Email sent successfully to");
    }
}
