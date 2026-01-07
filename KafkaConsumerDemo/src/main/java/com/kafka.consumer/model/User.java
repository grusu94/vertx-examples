package com.kafka.consumer.model;

public class User {
    private String username;
    private String lastname;
    private String firstname;
    private Integer age;
    private String nationality;

    public User() {
    }

    public User(String username, String lastname, String firstname, Integer age, String nationality) {
        this.username = username;
        this.lastname = lastname;
        this.firstname = firstname;
        this.age = age;
        this.nationality = nationality;
    }

    public static User of(String username, String lastname, String firstname, Integer age, String nationality) {
        return new User(username, lastname, firstname, age, nationality);
    }

    public String getUsername() {
        return username;
    }

    public void setUsername(String username) {
        this.username = username;
    }

    public String getLastname() {
        return lastname;
    }

    public void setLastname(String lastname) {
        this.lastname = lastname;
    }

    public String getFirstname() {
        return firstname;
    }

    public void setFirstname(String firstname) {
        this.firstname = firstname;
    }

    public Integer getAge() {
        return age;
    }

    public void setAge(Integer age) {
        this.age = age;
    }

    public String getNationality() {
        return nationality;
    }

    public void setNationality(String nationality) {
        this.nationality = nationality;
    }

    @Override
    public String toString() {
        return "User{" +
                "username='" + username + '\'' +
                ", lastname='" + lastname + '\'' +
                ", firstname='" + firstname + '\'' +
                ", age=" + age +
                ", nationality='" + nationality + '\'' +
                '}';
    }
}
